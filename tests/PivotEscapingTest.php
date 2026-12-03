<?php

declare(strict_types=1);

namespace Quill\Tests;

use PHPUnit\Framework\TestCase;
use Quill\Helpers\PivotTemplateHelper;

/**
 * Pivot distinct values come from the customer's database and are interpolated
 * into SQL twice: as a string literal (CASE WHEN col = '<value>') and as the
 * result column alias (AS "<value>"). These vectors pin the escaping for every
 * dialect; the same table is mirrored in the Node, Python, Go, Ruby and .NET SDKs.
 */
class PivotEscapingTest extends TestCase
{
    private const DIALECTS = ['postgresql', 'redshift', 'snowflake', 'clickhouse', 'mysql', 'bigquery', 'databricks', 'mssql'];

    /** @var array<string, list<string>> input => expected per dialect, in DIALECTS order */
    private const LITERAL_VECTORS = [
        "O'Brien" => ["O''Brien", "O''Brien", "O''Brien", "O''Brien", "O''Brien", "O\\'Brien", "O\\'Brien", "O''Brien"],
        'foo\\' => ['foo\\', 'foo\\', 'foo\\\\', 'foo\\\\', 'foo\\\\', 'foo\\\\', 'foo\\\\', 'foo\\'],
        "a\\'b" => ["a\\''b", "a\\''b", "a\\\\''b", "a\\\\''b", "a\\\\''b", "a\\\\\\'b", "a\\\\\\'b", "a\\''b"],
        "'); DROP TABLE t; --" => [
            "''); DROP TABLE t; --",
            "''); DROP TABLE t; --",
            "''); DROP TABLE t; --",
            "''); DROP TABLE t; --",
            "''); DROP TABLE t; --",
            "\\'); DROP TABLE t; --",
            "\\'); DROP TABLE t; --",
            "''); DROP TABLE t; --",
        ],
        "a\0b" => ['ab', 'ab', 'ab', 'ab', 'ab', 'ab', 'ab', 'ab'],
        'plain' => ['plain', 'plain', 'plain', 'plain', 'plain', 'plain', 'plain', 'plain'],
    ];

    /** @var array<string, list<string>> input => expected full alias (with delimiters) per dialect */
    private const ALIAS_VECTORS = [
        'say "hi"' => [
            '"say ""hi"""',
            '"say ""hi"""',
            '"say ""hi"""',
            '"say \\"hi\\""',
            '`say "hi"`',
            '`say "hi"`',
            '`say "hi"`',
            '[say "hi"]',
        ],
        'a`b' => ['"a`b"', '"a`b"', '"a`b"', '"a`b"', '`a``b`', '`a\\`b`', '`a``b`', '[a`b]'],
        'x]y[z' => ['"x]y[z"', '"x]y[z"', '"x]y[z"', '"x]y[z"', '`x]y[z`', '`x]y[z`', '`x]y[z`', '[x]]y[z]'],
        'foo\\' => ['"foo\\"', '"foo\\"', '"foo\\"', '"foo\\\\"', '`foo\\`', '`foo\\\\`', '`foo\\`', '[foo\\]'],
        'a/b' => ['"a/b"', '"a/b"', '"a/b"', '"a/b"', '`a/b`', '`aquill_forward_slashb`', '`a/b`', '[a/b]'],
    ];

    public function testStringLiteralEscaping(): void
    {
        foreach (self::LITERAL_VECTORS as $input => $expected) {
            foreach (self::DIALECTS as $i => $dialect) {
                $this->assertSame(
                    $expected[$i],
                    PivotTemplateHelper::processSingleQuotes((string) $input, $dialect),
                    "{$dialect}: " . var_export($input, true),
                );
            }
        }
    }

    public function testAliasIdentifierEscaping(): void
    {
        foreach (self::ALIAS_VECTORS as $input => $expected) {
            foreach (self::DIALECTS as $i => $dialect) {
                $this->assertSame(
                    $expected[$i],
                    PivotTemplateHelper::processColumnReference((string) $input, $dialect, '_', true),
                    "{$dialect}: " . var_export($input, true),
                );
            }
        }
    }

    public function testStripsNulFromIdentifiers(): void
    {
        $this->assertSame('ab', PivotTemplateHelper::escapeIdentifier("a\0b", 'postgresql'));
    }

    /** @var array<string, array{string, string}> */
    private const OPEN_BY_DIALECT = [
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
     * A saved pivot config carries hydrated column references, so the SDK sees an
     * already-quoted name on the second pass. Quoting it again must be a no-op or a
     * saved report would drift from a fresh one.
     */
    public function testQuoteIsIdempotentOverAnAlreadyQuotedName(): void
    {
        foreach (self::DIALECTS as $dialect) {
            [$open, $close] = self::OPEN_BY_DIALECT[$dialect];
            $once = PivotTemplateHelper::processColumnReference('status', $dialect, '_', true);
            $this->assertSame("{$open}status{$close}", $once, $dialect);
            $this->assertSame($once, PivotTemplateHelper::processColumnReference($once, $dialect, '_', true), $dialect);
        }
    }

    public function testDottedNameStaysQuotedPerPartOnARequote(): void
    {
        $this->assertSame('"dbo"."status"', PivotTemplateHelper::processColumnReference('"dbo"."status"', 'redshift'));
        $this->assertSame('[dbo].[status]', PivotTemplateHelper::processColumnReference('[dbo].[status]', 'mssql'));
        $this->assertSame('`dbo`.`status`', PivotTemplateHelper::processColumnReference('`dbo`.`status`', 'mysql'));

        // a saved config carries what hydration wrote: per-part at a reference,
        // and a single collapsed label at an alias
        $this->assertSame('"dbo.status"', PivotTemplateHelper::quoteIdentifier('"dbo"."status"', 'redshift'));
        $this->assertSame('[dbo.status]', PivotTemplateHelper::quoteIdentifier('[dbo].[status]', 'mssql'));
        $this->assertSame('`dbo.status`', PivotTemplateHelper::quoteIdentifier('`dbo`.`status`', 'mysql'));
    }

    private function countUnescapedSingleQuotes(string $sql, string $dialect): int
    {
        // After removing every escaped quote form, the remaining quotes must pair up.
        if (in_array($dialect, ['bigquery', 'databricks', 'clickhouse', 'mysql', 'snowflake'], true)) {
            $sql = str_replace(['\\\\', "\\'"], '', $sql);
        }
        return substr_count(str_replace("''", '', $sql), "'");
    }

    public function testHydratedSqlStaysWellFormedUnderHostileValues(): void
    {
        $template = 'WITH quill_alias AS (SELECT {{QUILL_PIVOT_COLUMN_ALIASES}} FROM t) '
            . 'SELECT r, {{QUILL_PIVOT_COLUMNS}} FROM quill_alias GROUP BY r';
        $hostile = ['foo\\', "O'Brien", "'); DROP TABLE t; --"];

        foreach (self::DIALECTS as $dialect) {
            $config = [
                'columnField' => 'c',
                'rowField' => 'r',
                'requiresDistinctValues' => true,
                'databaseType' => $dialect,
                'aggregations' => [['aggregationType' => 'count', 'valueField' => '']],
            ];
            $sql = PivotTemplateHelper::hydratePivotTemplate($template, $hostile, $config);
            $this->assertStringNotContainsString('{{QUILL_PIVOT', $sql, $dialect);
            $this->assertSame(0, $this->countUnescapedSingleQuotes($sql, $dialect) % 2, "{$dialect}: {$sql}");
            foreach ($hostile as $value) {
                $this->assertStringContainsString(
                    "= '" . PivotTemplateHelper::processSingleQuotes($value, $dialect) . "'",
                    $sql,
                    $dialect,
                );
            }
            $this->assertStringNotContainsString("= ''); DROP TABLE t; --'", $sql, $dialect);
        }
    }

    /**
     * SQL Server has no boolean expressions: a BIT column must be compared to 1.
     * Mirrored in the Node, Python, Go, Ruby and .NET SDKs.
     */
    public function testBoolValueFieldsPerDialect(): void
    {
        $template = 'WITH quill_alias AS (SELECT {{QUILL_PIVOT_COLUMN_ALIASES}} FROM t) '
            . 'SELECT r, {{QUILL_PIVOT_COLUMNS}} FROM quill_alias GROUP BY r';
        $cases = [
            'mssql' => [
                'THEN CASE WHEN [flag] = 1 THEN 1 ELSE 0 END END',
                'THEN CASE WHEN [returned] = 1 THEN 1 ELSE 0 END END',
            ],
            'postgresql' => [
                'THEN CASE WHEN "flag" THEN 1 ELSE 0 END END',
                'THEN CASE WHEN "returned" THEN 1 ELSE 0 END END',
            ],
        ];

        foreach ($cases as $dialect => $wants) {
            $config = [
                'columnField' => 'c',
                'rowField' => 'r',
                'requiresDistinctValues' => true,
                'databaseType' => $dialect,
                'aggregations' => [
                    ['aggregationType' => 'sum', 'valueField' => 'flag', 'valueFieldType' => 'bool'],
                    [
                        'aggregationType' => 'percentage',
                        'valueField' => 'amount',
                        'valueFieldType' => 'numeric',
                        'valueField2' => 'returned',
                        'valueField2Type' => 'bool',
                    ],
                ],
            ];
            $sql = PivotTemplateHelper::hydratePivotTemplate($template, ['east'], $config);
            foreach ($wants as $want) {
                $this->assertStringContainsString($want, $sql, $dialect);
            }
        }
    }

    /**
     * GREATEST only exists from SQL Server 2022, so mssql floors the percentage
     * denominator with a CASE. Mirrored in the Node, Python, Go, Ruby and .NET SDKs.
     */
    public function testPercentageDenominatorsPerDialect(): void
    {
        $template = 'WITH quill_alias AS (SELECT {{QUILL_PIVOT_COLUMN_ALIASES}} FROM t) '
            . 'SELECT r, {{QUILL_PIVOT_COLUMNS}} FROM quill_alias GROUP BY r';
        $cases = [
            'mssql' => [
                '/ (CASE WHEN sum([amount]) > 1 THEN sum([amount]) ELSE 1 END) AS',
                "/ (CASE WHEN sum(CASE WHEN [c] = 'east' THEN [total] END) > 1 "
                    . "THEN sum(CASE WHEN [c] = 'east' THEN [total] END) ELSE 1 END) AS",
            ],
            'postgresql' => [
                '/ GREATEST(sum("amount"), 1) AS',
                '/ GREATEST(sum(CASE WHEN "c" = \'east\' THEN "total" END), 1) AS',
            ],
        ];

        foreach ($cases as $dialect => $wants) {
            $config = [
                'columnField' => 'c',
                'rowField' => 'r',
                'requiresDistinctValues' => true,
                'databaseType' => $dialect,
                'aggregations' => [
                    ['aggregationType' => 'percentage', 'valueField' => 'amount', 'valueFieldType' => 'numeric'],
                    [
                        'aggregationType' => 'percentage',
                        'valueField' => 'amount',
                        'valueFieldType' => 'numeric',
                        'valueField2' => 'total',
                        'valueField2Type' => 'numeric',
                    ],
                ],
            ];
            $sql = PivotTemplateHelper::hydratePivotTemplate($template, ['east'], $config);
            foreach ($wants as $want) {
                $this->assertStringContainsString($want, $sql, $dialect);
            }
            if ($dialect === 'mssql') {
                $this->assertStringNotContainsString('GREATEST', $sql);
            }
        }
    }
}
