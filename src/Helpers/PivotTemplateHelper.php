<?php

declare(strict_types=1);

namespace Quill\Helpers;

/**
 * Pivot Template System - SDK SIDE
 *
 * Port of node-sdk/src/utils/pivotTemplate.ts. The metadata server returns a
 * SQL template plus a distinctValuesQuery; the SDK runs that query against the
 * customer database, then hydrates the template with the distinct values.
 */
class PivotTemplateHelper
{
    public const MAX_PIVOT_UNIQUE_VALUES = 250;
    public const PIVOT_COLUMN_MARKER = '{{QUILL_PIVOT_COLUMNS}}';
    public const PIVOT_COLUMN_ALIAS_MARKER = '{{QUILL_PIVOT_COLUMN_ALIASES}}';

    // ------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------

    /**
     * Dialects whose single-quoted string literals treat backslash as an escape
     * character, so a backslash in the value must itself be escaped or a trailing
     * `\` would swallow the closing quote. Postgres (standard_conforming_strings,
     * the default) and MSSQL treat backslash literally.
     */
    private const BACKSLASH_ESCAPES_IN_STRINGS = ['snowflake', 'clickhouse', 'mysql', 'bigquery', 'databricks'];

    /** Dialects whose quoted identifiers treat backslash as an escape character. */
    private const BACKSLASH_ESCAPES_IN_IDENTIFIERS = ['clickhouse', 'bigquery'];

    /** NUL can terminate the statement in some drivers; it is never valid data here. */
    private static function stripNul(string $value): string
    {
        return str_replace("\0", '', $value);
    }

    /**
     * Escapes $value for use inside a single-quoted SQL string literal. The
     * distinct values this is applied to come from the customer's database, so
     * they must be treated as hostile.
     *
     * `''` is the portable quote escape and is what MSSQL and Postgres require.
     * BigQuery and Databricks do not treat `''` as an escape (adjacent literals
     * concatenate instead), so they get `\'`; their backslashes are escaped first
     * so the result is unambiguous.
     */
    public static function processSingleQuotes(string $value, string $databaseType): string
    {
        $dialect = strtolower($databaseType);
        $escaped = self::stripNul($value);
        if (in_array($dialect, self::BACKSLASH_ESCAPES_IN_STRINGS, true)) {
            $escaped = str_replace('\\', '\\\\', $escaped);
        }
        if ($dialect === 'bigquery' || $dialect === 'databricks') {
            return str_replace("'", "\\'", $escaped);
        }
        return str_replace("'", "''", $escaped);
    }

    /**
     * Escapes $name for use inside a quoted identifier (the pivot column alias).
     * Returns the body only; the caller adds the delimiters. The delimiter is
     * doubled rather than stripped so the alias round-trips to the distinct value.
     */
    public static function escapeIdentifier(string $name, string $databaseType): string
    {
        $dialect = strtolower($databaseType);
        $escaped = self::stripNul($name);
        if (in_array($dialect, self::BACKSLASH_ESCAPES_IN_IDENTIFIERS, true)) {
            $escaped = str_replace('\\', '\\\\', $escaped);
        }
        return match ($dialect) {
            'postgresql', 'redshift', 'snowflake' => str_replace('"', '""', $escaped),
            'clickhouse' => str_replace('"', '\\"', $escaped),
            'mysql', 'databricks' => str_replace('`', '``', $escaped),
            'bigquery' => str_replace('`', '\\`', $escaped),
            'mssql' => str_replace(']', ']]', $escaped),
            default => $escaped,
        };
    }

    /**
     * Aggregate names that may be emitted as a bare function name. This is
     * exactly the `aggregationType` enum on the Pivot schema. The value is
     * concatenated straight into SQL with no re-parse, so anything not on this
     * list has to degrade to something that is definitely a function.
     *
     * `percentage` is deliberately absent: it is not a SQL function. Its normal
     * path is a dedicated branch in the template generator, and it only reaches
     * here when that branch has already been skipped.
     */
    private const AGGREGATE_FUNCTIONS = [
        'sum' => 'sum',
        'average' => 'AVG',
        'avg' => 'avg',
        'min' => 'min',
        'max' => 'max',
        'count' => 'count',
    ];

    public static function processAggType(?string $aggType, bool $hasColumnField = false): string
    {
        $requested = strtolower(trim($aggType ?? ''));
        // A count over a bool is summed so the boolean is counted, not reported
        // as a boolean; a percentage that fell through keeps the same semantics.
        if (in_array($requested, ['count', 'percentage'], true) && $hasColumnField) {
            return 'SUM';
        }
        return self::AGGREGATE_FUNCTIONS[$requested] ?? 'count';
    }

    private static function getFloatTypeName(string $databaseType): string
    {
        return match (strtolower($databaseType)) {
            'bigquery' => 'FLOAT64',
            'clickhouse', 'click' => 'Nullable(Float64)',
            default => 'FLOAT',
        };
    }

    private static function castToFloat(string $expression, string $databaseType): string
    {
        return 'CAST(' . $expression . ' AS ' . self::getFloatTypeName($databaseType) . ')';
    }

    /** The delimiter pair each dialect uses for a quoted identifier. */
    private const IDENTIFIER_DELIMITERS = [
        'postgresql' => ['"', '"'],
        'redshift' => ['"', '"'],
        'snowflake' => ['"', '"'],
        'clickhouse' => ['"', '"'],
        'mysql' => ['`', '`'],
        'bigquery' => ['`', '`'],
        'databricks' => ['`', '`'],
        'mssql' => ['[', ']'],
    ];

    /**
     * Removes one *matching* outer quote pair and undoes the body escaping.
     * Config text that already went through hydration (a saved pivot carries its
     * hydrated column references) is pre-quoted, and quoting it again has to be
     * a fixed point: `"a""b"` must come back as `a"b` rather than being escaped
     * on top of itself.
     *
     * The inverse follows the dialect's own escape. The doubling dialects
     * collapse `""` back to `"`; ClickHouse and BigQuery read a backslash as the
     * escape and need `\"` decoded to `"` (and `\\` to `\`). One pass either way
     * keeps the two backslash forms in order, which two chained replaces would
     * not.
     */
    private static function unquotePart(string $part, string $open, string $close, string $dialect): string
    {
        if (strlen($part) < 2 || !str_starts_with($part, $open) || !str_ends_with($part, $close)) {
            return $part;
        }
        $body = substr($part, 1, -1);
        if (!in_array($dialect, self::BACKSLASH_ESCAPES_IN_IDENTIFIERS, true)) {
            return str_replace($close . $close, $close, $body);
        }
        $decoded = '';
        $length = strlen($body);
        for ($i = 0; $i < $length; $i++) {
            if ($body[$i] === '\\' && $i + 1 < $length) {
                $decoded .= $body[++$i];
                continue;
            }
            $decoded .= $body[$i];
        }
        return $decoded;
    }

    /**
     * Collapses a per-part quoted qualification into a single label. A saved
     * pivot stores what hydration wrote at a *reference* (`"dbo"."status"`), but
     * an alias is one label and `AS "a"."b"` is a syntax error, so each part is
     * stripped of its own delimiters first. A value that is not delimited part
     * by part is left alone, so a single label containing a dot is not split.
     */
    public static function collapseQualifiedIdentifier(string $value, string $databaseType): string
    {
        $dialect = strtolower($databaseType);
        [$open, $close] = self::IDENTIFIER_DELIMITERS[$dialect] ?? ['"', '"'];
        $parts = explode('.', $value);
        if (count($parts) < 2) {
            return $value;
        }
        // a fully delimited single label (`"a.b"`) is not a qualification
        if (self::unquotePart($value, $open, $close, $dialect) !== $value) {
            $inner = substr($value, 1, -1);
            if (!str_contains($inner, $open) && !str_contains($inner, $close)) {
                return $value;
            }
        }
        $unquoted = [];
        foreach ($parts as $part) {
            $bare = self::unquotePart($part, $open, $close, $dialect);
            if ($bare === $part) {
                return $value;
            }
            $unquoted[] = $bare;
        }
        return implode('.', $unquoted);
    }

    /**
     * Quotes $column as one identifier label. quoteColumnReference() is the
     * variant that treats a dot as a qualification; an output alias must use
     * this one, because `AS "a"."b"` is a syntax error and an alias is a
     * single label even when the name contains a dot.
     */
    public static function quoteIdentifier(string $column, string $databaseType): string
    {
        $dialect = strtolower($databaseType);
        [$open, $close] = self::IDENTIFIER_DELIMITERS[$dialect] ?? ['"', '"'];
        $part = self::escapeIdentifier(
            self::unquotePart(self::collapseQualifiedIdentifier($column, $databaseType), $open, $close, $dialect),
            $databaseType,
        );
        if ($dialect === 'bigquery') {
            $part = str_replace('/', 'quill_forward_slash', $part);
        }
        return $open . $part . $close;
    }

    /**
     * Quotes $column as a reference, where a dot is a qualification
     * (`job.status` becomes `"job"."status"`). A single fully delimited label
     * may contain dots itself, so it is not a qualification.
     */
    public static function quoteColumnReference(string $column, string $databaseType): string
    {
        $dialect = strtolower($databaseType);
        [$open, $close] = self::IDENTIFIER_DELIMITERS[$dialect] ?? ['"', '"'];
        $parts = explode('.', $column);
        if (count($parts) === 1) {
            return self::quoteIdentifier($column, $databaseType);
        }
        // a single fully delimited label may itself contain dots (`"a.b"`), so a
        // value whose delimiters wrap the whole thing is one label
        if (self::unquotePart($column, $open, $close, $dialect) !== $column) {
            $inner = substr($column, 1, -1);
            if (!str_contains($inner, $open) && !str_contains($inner, $close)) {
                return self::quoteIdentifier($column, $databaseType);
            }
        }
        return implode('.', array_map(
            fn(string $part): string => self::quoteIdentifier(self::unquotePart($part, $open, $close, $dialect), $databaseType),
            $parts,
        ));
    }

    public static function processColumnReference(
        string $column,
        string $databaseType,
        ?string $fallbackOnNull = null,
        bool $isColumnFieldAlias = false,
        bool $isValueFieldAlias = false,
    ): string {
        if ($column === '') {
            return self::quoteIdentifier($fallbackOnNull ?: '_', $databaseType);
        }

        // Quoting is positional: an alias is one label, a reference is quoted
        // per part. The server writes the alias and the SDK references it, so
        // the two have to agree exactly.
        if ($isColumnFieldAlias || $isValueFieldAlias) {
            return self::quoteIdentifier($column, $databaseType);
        }

        return self::quoteColumnReference($column, $databaseType);
    }

    /**
     * $valueField arrives as an already resolved alias, so it is re-quoted as
     * one label rather than re-split on its dots.
     */
    public static function processValueField(string $aggType, string $databaseType, string $valueField): string
    {
        if ($aggType === 'min' || $aggType === 'max' || strtolower($aggType) === 'average') {
            return self::quoteIdentifier($valueField, $databaseType) . ' ELSE null';
        }
        if ($aggType === 'count') {
            return '1 ELSE 0';
        }
        return $valueField !== ''
            ? self::quoteIdentifier($valueField, $databaseType) . ' ELSE 0'
            : '1 ELSE 0';
    }

    /**
     * A bool value field is aggregated as 0/1. SQL Server has no boolean
     * expressions, so a BIT column cannot stand alone as a CASE condition there.
     */
    public static function boolToIntExpr(string $boolColumn, string $databaseType): string
    {
        $condition = strtolower($databaseType) === 'mssql' ? "{$boolColumn} = 1" : $boolColumn;
        return "CASE WHEN {$condition} THEN 1 ELSE 0 END";
    }

    /**
     * Floor a percentage denominator at 1 so an empty group divides by 1, not 0.
     * GREATEST only exists from SQL Server 2022, so mssql spells it out.
     */
    public static function atLeastOne(string $expr, string $databaseType): string
    {
        return strtolower($databaseType) === 'mssql'
            ? "(CASE WHEN {$expr} > 1 THEN {$expr} ELSE 1 END)"
            : "GREATEST({$expr}, 1)";
    }

    // ------------------------------------------------------------------
    // matchCasing (mirrors node-sdk)
    // ------------------------------------------------------------------

    public static function matchCasing(?string $text, ?string $template): string
    {
        if (!$text || !$template) {
            return $text ?? '';
        }
        if (preg_match('/^[A-Z][a-z]*([A-Z][a-z]*)*$/', $template)) {
            return preg_replace_callback('/\b\w/', fn($m): string => strtoupper($m[0]), strtolower($text));
        }
        if (preg_match('/^[a-z]+([A-Z][a-z]*)*$/', $template)) {
            return strtolower(preg_replace_callback('/_./', fn($m): string => strtoupper(substr($m[0], 1)), $text));
        }
        if (preg_match('/^[a-z0-9]+(_[a-z0-9]+)*$/', $template)) {
            return preg_replace_callback('/[A-Z]/', fn($m): string => '_' . strtolower($m[0]), $text);
        }
        if (preg_match('/^[a-z]+$/', $template)) {
            return strtolower($text);
        }
        if (preg_match('/^[A-Z]+$/', $template)) {
            return strtoupper($text);
        }
        if (preg_match('/^[A-Z][a-z]*$/', $template)) {
            return strtoupper(substr($text, 0, 1)) . strtolower(substr($text, 1));
        }
        if (preg_match('/^[A-Z][A-Z0-9]*(_[A-Z0-9]+)*$/', $template)) {
            return strtoupper(ltrim(preg_replace('/([A-Z])/', '_$1', $text), '_'));
        }
        return $text;
    }

    // ------------------------------------------------------------------
    // Distinct values parsing
    // ------------------------------------------------------------------

    /** Parses a Postgres array literal such as {a,"b, c",NULL}. */
    private static function parsePgArrayLiteral(string $literal): array
    {
        $literal = trim($literal);
        if (strlen($literal) < 2 || $literal[0] !== '{' || !str_ends_with($literal, '}')) {
            return [];
        }
        $inner = substr($literal, 1, -1);
        if ($inner === '') {
            return [];
        }
        $values = [];
        $current = '';
        $inQuotes = false;
        $quoted = false;
        $len = strlen($inner);
        for ($i = 0; $i < $len; $i++) {
            $c = $inner[$i];
            if ($inQuotes && $c === '\\' && $i + 1 < $len) {
                $current .= $inner[++$i];
            } elseif ($c === '"') {
                $inQuotes = !$inQuotes;
                $quoted = true;
            } elseif ($c === ',' && !$inQuotes) {
                $values[] = (!$quoted && $current === 'NULL') ? '' : $current;
                $current = '';
                $quoted = false;
            } else {
                $current .= $c;
            }
        }
        $values[] = (!$quoted && $current === 'NULL') ? '' : $current;
        return $values;
    }

    /**
     * Extracts the string_values column of the first row of a distinctValuesQuery
     * result (one entry of runQueries()['queryResults']).
     */
    public static function parseDistinctValues(?array $queryResult, string $databaseType): array
    {
        if (empty($queryResult['rows'])) {
            return [];
        }
        $row = $queryResult['rows'][0];
        $raw = $row['string_values'] ?? null;
        if ($raw === null) {
            return [];
        }

        $values = [];
        if (is_array($raw)) {
            $values = $raw;
        } elseif (is_string($raw)) {
            $raw = trim($raw);
            if (strtolower($databaseType) === 'mssql') {
                $values = array_map(trim(...), explode(',', $raw));
            } elseif (str_starts_with($raw, '[')) {
                $decoded = json_decode($raw, true);
                $values = is_array($decoded) ? $decoded : [];
            } elseif (str_starts_with($raw, '{')) {
                $values = self::parsePgArrayLiteral($raw);
            }
        }

        $values = array_filter($values, fn($v): bool => $v !== null && $v !== '');
        return array_values(array_map(fn($v): string => (string) $v, $values));
    }

    // ------------------------------------------------------------------
    // Template hydration
    // ------------------------------------------------------------------

    /**
     * Hydrates a pivot query template with actual distinct values.
     * Mirrors node-sdk hydratePivotTemplate.
     */
    public static function hydratePivotTemplate(string $template, array $distinctValues, array $config): string
    {
        $columnField = $config['columnField'] ?? null;
        $rowField = $config['rowField'] ?? null;
        $aggregations = $config['aggregations'] ?? [];
        $databaseType = $config['databaseType'] ?? 'postgresql';

        if (empty($config['requiresDistinctValues']) || !$columnField || !$rowField) {
            return $template;
        }

        // Values arrive untyped from the driver (a numeric pivot column comes
        // back as an int), and everything downstream is string-typed.
        $filteredValues = array_map(
            static fn($value): string => (string) $value,
            array_slice(
                array_values(array_filter($distinctValues, fn($v): bool => $v !== null && $v !== '')),
                0,
                self::MAX_PIVOT_UNIQUE_VALUES,
            ),
        );

        $columnFieldAlias = self::processColumnReference($columnField, $databaseType, null, false, true);
        $rowFieldAlias = self::processColumnReference($rowField, $databaseType, null, false, true);

        $columnAliases = [
            self::processColumnReference($rowField, $databaseType, null, true) . ' AS ' . $rowFieldAlias,
        ];
        $caseWhenColumns = [];
        $seenAggs = [];

        foreach ($aggregations as $agg) {
            $aggType = $agg['aggregationType'] ?? '';
            $valueField = $agg['valueField'] ?? '';
            $valueField2 = $agg['valueField2'] ?? '';
            $valueFieldType = $agg['valueFieldType'] ?? null;
            $valueField2Type = $agg['valueField2Type'] ?? null;

            $seenAggs[$aggType][$valueField] = ($seenAggs[$aggType][$valueField] ?? 0) + 1;
            $disambiguationIndex = (string) $seenAggs[$aggType][$valueField];
            if ($disambiguationIndex === '1') {
                $disambiguationIndex = '';
            }

            $valueFieldAlias = self::processColumnReference(
                $valueField ?: $rowField,
                $databaseType,
                null,
                false,
                true,
            );
            $valueAliasSubstring = $valueField !== ''
                ? self::processColumnReference($valueField, $databaseType, null, true) . ' AS ' . $valueFieldAlias
                : '';

            $disambiguationField = array_sum($seenAggs[$aggType]) > 1
                ? "_{$valueField}{$disambiguationIndex}"
                : '';
            $disambiguation = '';
            if (count($aggregations) > 1) {
                $disambiguation = $disambiguationField !== ''
                    ? $disambiguationField . '_' . self::matchCasing($aggType, $valueField)
                    : '_' . $aggType;
            }

            $hasValueField = $valueField !== '';
            if ($valueFieldType === 'bool') {
                $valueExpr = self::boolToIntExpr($valueFieldAlias, $databaseType);
            } elseif ($aggType === 'percentage' && !$hasValueField) {
                $valueExpr = '1 ELSE 0';
            } else {
                $valueExpr = self::processValueField($aggType, $databaseType, $valueFieldAlias);
            }

            if ($aggType === 'percentage') {
                $hasAnyValueField = $valueField !== '' || $valueField2 !== '';
                $valueField2Alias = self::processColumnReference(
                    $valueField2 ?: ($valueField ?: 'count'),
                    $databaseType,
                    null,
                    false,
                    true,
                );
                $value2Expr = ($valueField2Type ?? $valueFieldType) === 'bool'
                    ? self::boolToIntExpr($valueField2Alias, $databaseType)
                    : $valueField2Alias;
                $value2AliasSubstring = ($valueField2 !== '' && $valueField !== $valueField2)
                    ? self::processColumnReference($valueField2, $databaseType, null, true) . ' AS ' . $valueField2Alias
                    : '';

                if ($valueField === $valueField2 || $valueField2 === '') {
                    $denominatorExpr = $hasAnyValueField ? "sum({$value2Expr})" : 'COUNT(*)';
                    foreach ($filteredValues as $column) {
                        $numerator = sprintf(
                            "sum(CASE WHEN %s = '%s' THEN %s END)",
                            $columnFieldAlias,
                            self::processSingleQuotes($column, $databaseType),
                            $valueExpr,
                        );
                        $caseWhenColumns[] = sprintf(
                            '%s / %s AS %s',
                            self::castToFloat($numerator, $databaseType),
                            self::atLeastOne($denominatorExpr, $databaseType),
                            self::processColumnReference($column . $disambiguation, $databaseType, '_', true),
                        );
                    }
                } else {
                    foreach ($filteredValues as $column) {
                        $quoted = self::processSingleQuotes($column, $databaseType);
                        $numerator = sprintf(
                            "sum(CASE WHEN %s = '%s' THEN %s END)",
                            $columnFieldAlias,
                            $quoted,
                            $valueExpr,
                        );
                        $denominator = sprintf(
                            "sum(CASE WHEN %s = '%s' THEN %s END)",
                            $columnFieldAlias,
                            $quoted,
                            $value2Expr,
                        );
                        $caseWhenColumns[] = sprintf(
                            '%s / %s AS %s',
                            self::castToFloat($numerator, $databaseType),
                            self::atLeastOne($denominator, $databaseType),
                            self::processColumnReference($column . $disambiguation, $databaseType, '_', true),
                        );
                    }
                    if ($value2AliasSubstring !== '') {
                        $columnAliases[] = $value2AliasSubstring;
                    }
                }
            } else {
                foreach ($filteredValues as $column) {
                    $caseWhenColumns[] = sprintf(
                        "%s(CASE WHEN %s = '%s' THEN %s END) AS %s",
                        self::processAggType($aggType, true),
                        $columnFieldAlias,
                        self::processSingleQuotes($column, $databaseType),
                        $valueExpr,
                        self::processColumnReference($column . $disambiguation, $databaseType, '_', true),
                    );
                }
            }

            if ($valueAliasSubstring !== '') {
                $columnAliases[] = $valueAliasSubstring;
            }
        }

        $columnAliases[] = self::processColumnReference($columnField, $databaseType, null, true) . ' AS ' . $columnFieldAlias;
        $uniqueColumnAliases = array_values(array_unique($columnAliases));

        $hydrated = str_replace(self::PIVOT_COLUMN_ALIAS_MARKER, implode(', ', $uniqueColumnAliases), $template);
        if (count($caseWhenColumns) === 0) {
            $hydrated = preg_replace('/,\s*\{\{QUILL_PIVOT_COLUMNS\}\}/', '', $hydrated);
            $hydrated = preg_replace('/\s*\{\{QUILL_PIVOT_COLUMNS\}\},?/', '', $hydrated);
            return str_replace(self::PIVOT_COLUMN_MARKER, '', $hydrated);
        }
        return str_replace(self::PIVOT_COLUMN_MARKER, implode(', ', $caseWhenColumns), $hydrated);
    }
}
