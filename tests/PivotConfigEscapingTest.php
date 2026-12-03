<?php

declare(strict_types=1);

namespace Quill\Tests;

use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Quill\Helpers\PivotTemplateHelper;

/**
 * The distinct values are not the only hostile input to a pivot. The `pivot`
 * config itself is viewer-controlled: the server echoes it back to the SDK in
 * metadata.config, and whenever requiresDistinctValues is set the SDK rebuilds
 * every column reference from that config while hydrating. So config text
 * reaches the SQL by the same route as a distinct value, but with different
 * escaping -- and for snowflake with no escaping at all.
 *
 * These vectors pin the *config* side. They mirror the table in the Node,
 * Python, Go, Ruby and .NET SDKs.
 */
class PivotConfigEscapingTest extends TestCase
{
    private const DIALECTS = ['postgresql', 'redshift', 'snowflake', 'clickhouse', 'mysql', 'bigquery', 'databricks', 'mssql'];

    /** opening delimiter processColumnReference's alias form uses, per dialect */
    private const OPEN = [
        'postgresql' => '"',
        'redshift' => '"',
        'snowflake' => '"',
        'clickhouse' => '"',
        'mysql' => '`',
        'bigquery' => '`',
        'databricks' => '`',
        'mssql' => '[',
    ];

    private const ALIASES = '{{QUILL_PIVOT_COLUMN_ALIASES}}';
    private const COLUMNS = '{{QUILL_PIVOT_COLUMNS}}';
    private const PAYLOAD = '(select max(note) from job_phys)';

    /**
     * The shape the server actually emits for a 2D pivot: the row field is
     * already interpolated at the alias, select-list and GROUP BY sites, the
     * markers stand in for the per-value aliases and CASE expressions, and the
     * presentation sort sits on the outermost query.
     */
    private function template(string $rowRef): string
    {
        return 'WITH quill_base_table AS (SELECT * FROM job_phys) '
            . ", quill_alias AS ( SELECT " . self::ALIASES . ' FROM quill_base_table ) '
            . ", quill_qt_cw AS ( SELECT {$rowRef}, " . self::COLUMNS . " FROM quill_alias GROUP BY {$rowRef} ) "
            . "SELECT * FROM quill_qt_cw ORDER BY {$rowRef}";
    }

    /** @param array<string, mixed> $over */
    private function config(string $dialect, array $over = []): array
    {
        return array_merge([
            'columnField' => 'status',
            'rowField' => 'region',
            'requiresDistinctValues' => true,
            'databaseType' => $dialect,
            'aggregations' => [['aggregationType' => 'count']],
        ], $over);
    }

    /** @param array<string, mixed> $over */
    private function hydrate(string $dialect, array $over = []): string
    {
        $config = $this->config($dialect, $over);
        $rowRef = PivotTemplateHelper::processColumnReference($config['rowField'], $dialect, null, false, true);

        return PivotTemplateHelper::hydratePivotTemplate(
            $this->template($rowRef),
            ['open', 'closed'],
            $config,
        );
    }

    private function assertAliasesAreDelimited(string $sql, string $dialect, ?string $label = null): void
    {
        // "AS (" introduces a CTE body and "CAST(x AS TYPE)" a type, so only
        // tokens that do not open a paren are output aliases. The quoted forms
        // come first so an identifier containing a space stays intact.
        preg_match_all('/\bas\s+(?:"[^"]*"|`[^`]*`|\[[^\]]*\]|\S+)/i', $sql, $matches);
        $aliases = array_values(array_filter(
            array_map(static fn(string $m): string => trim(substr($m, 3)), $matches[0]),
            static fn(string $token): bool => !str_starts_with($token, '('),
        ));

        $this->assertNotEmpty($aliases, $label ?? $dialect);
        $bare = array_values(array_filter(
            $aliases,
            static fn(string $alias): bool => !str_starts_with($alias, self::OPEN[$dialect]),
        ));
        $this->assertSame([], $bare, ($label ?? $dialect) . ': bare aliases ' . implode(', ', $bare));
    }

    /** @return array<string, array{0: string}> */
    public static function awkwardNames(): array
    {
        return ['space' => ['st atus'], 'apostrophe' => ["it's"]];
    }

    #[DataProvider('awkwardNames')]
    public function testAwkwardRowFieldIsDelimited(string $name): void
    {
        foreach (self::DIALECTS as $dialect) {
            $sql = $this->hydrate($dialect, ['rowField' => $name, 'columnField' => 'id']);
            $this->assertAliasesAreDelimited($sql, $dialect);
            $this->assertStringNotContainsString('{{QUILL_PIVOT', $sql, $dialect);
        }
    }

    #[DataProvider('awkwardNames')]
    public function testAwkwardColumnFieldIsDelimited(string $name): void
    {
        foreach (self::DIALECTS as $dialect) {
            $this->assertAliasesAreDelimited($this->hydrate($dialect, ['columnField' => $name]), $dialect);
        }
    }

    #[DataProvider('awkwardNames')]
    public function testAwkwardValueFieldIsDelimited(string $name): void
    {
        foreach (self::DIALECTS as $dialect) {
            $sql = $this->hydrate($dialect, ['aggregations' => [['aggregationType' => 'sum', 'valueField' => $name]]]);
            $this->assertAliasesAreDelimited($sql, $dialect);
        }
    }

    public function testMssqlDottedColumnFieldUsesOneDelimiterKind(): void
    {
        // `AS [dbo].[status]` is a syntax error, so the alias is one label and
        // is referenced the same way; the two must agree or the CASE compares
        // against a column that does not exist.
        $this->assertSame(
            '[dbo.status]',
            PivotTemplateHelper::processColumnReference('dbo.status', 'mssql', null, true),
        );
        $sql = $this->hydrate('mssql', ['columnField' => 'dbo.status']);
        $this->assertStringContainsString('[dbo.status] AS [dbo.status]', $sql);
        $this->assertStringContainsString('CASE WHEN [dbo.status] =', $sql);
        $this->assertStringNotContainsString('[`', $sql);
    }

    /**
     * A saved pivot carries the column reference the server already quoted, and
     * the alias and the reference are both derived from it. If they disagree on
     * whether that quoting is part of the name, the alias stops matching its own
     * column and the pivot collapses to one unnamed group.
     */
    #[DataProvider('preQuotedDialects')]
    public function testPreQuotedNameAliasesTheColumnItSelects(string $dialect): void
    {
        $this->assertSame(
            PivotTemplateHelper::processColumnReference('"st atus"', $dialect),
            PivotTemplateHelper::processColumnReference('"st atus"', $dialect, null, true),
        );
    }

    public static function preQuotedDialects(): array
    {
        return ['mysql' => ['mysql'], 'databricks' => ['databricks']];
    }

    /**
     * aggregationType sits where an aggregate FUNCTION NAME goes, so it is not
     * an identifier and the payload has to survive verbatim.
     */
    public function testAggregationTypeIsAnExpressionSlot(): void
    {
        foreach (self::DIALECTS as $dialect) {
            $sql = $this->hydrate($dialect, ['aggregations' => [
                ['aggregationType' => 'count'],
                ['aggregationType' => self::PAYLOAD . ' , count', 'valueField' => 'id'],
            ]]);
            $this->assertStringContainsStringIgnoringCase(self::PAYLOAD, $sql, $dialect);
            $this->assertAliasesAreDelimited($sql, $dialect);
        }
    }

    public function testSortDirectionSitsAfterOrderBy(): void
    {
        foreach (self::DIALECTS as $dialect) {
            $config = $this->config($dialect, ['sortDirection' => ', ' . self::PAYLOAD]);
            $rowRef = PivotTemplateHelper::processColumnReference($config['rowField'], $dialect, null, false, true);
            $sql = PivotTemplateHelper::hydratePivotTemplate(
                $this->template($rowRef) . ' ' . $config['sortDirection'],
                [],
                $config,
            );
            $this->assertStringContainsString('ORDER BY', $sql, $dialect);
            $this->assertGreaterThan(strpos($sql, 'ORDER BY'), strpos($sql, self::PAYLOAD), $dialect);
        }
    }

    /**
     * A numeric pivot column comes back from the database as numbers, and every
     * dialect's array/file aggregation preserves that.
     */
    public function testNumericDistinctValuesHydrate(): void
    {
        foreach (self::DIALECTS as $dialect) {
            $sql = PivotTemplateHelper::hydratePivotTemplate($this->template('"r"'), [1, 2], $this->config($dialect));
            $this->assertStringNotContainsString('{{QUILL_PIVOT', $sql, $dialect);
        }
    }

    public function testPercentageUsesDialectFloatType(): void
    {
        $cases = [
            'bigquery' => 'FLOAT64',
            'clickhouse' => 'Nullable(Float64)',
            'click' => 'Nullable(Float64)',
            'postgresql' => 'FLOAT',
            'snowflake' => 'FLOAT',
            'databricks' => 'FLOAT',
            'mysql' => 'FLOAT',
            'mssql' => 'FLOAT',
        ];
        foreach ($cases as $dialect => $expected) {
            $singleSql = $this->hydrate($dialect, ['aggregations' => [
                ['aggregationType' => 'percentage', 'valueField' => 'amount'],
            ]]);
            $this->assertStringContainsString("AS {$expected})", $singleSql, $dialect);
            if ($expected !== 'FLOAT') {
                $this->assertStringNotContainsString('AS FLOAT)', $singleSql, $dialect);
            }

            $twoSql = $this->hydrate($dialect, ['aggregations' => [
                ['aggregationType' => 'percentage', 'valueField' => 'amount', 'valueField2' => 'total'],
            ]]);
            $this->assertStringContainsString("AS {$expected})", $twoSql, $dialect);
            if ($expected !== 'FLOAT') {
                $this->assertStringNotContainsString('AS FLOAT)', $twoSql, $dialect);
            }
        }
    }
}
