<?php

declare(strict_types=1);

namespace Quill\Tests;

use DateTimeImmutable;
use DateTimeZone;
use Google\Cloud\BigQuery\BigQueryClient;
use Google\Cloud\BigQuery\Bytes;
use InvalidArgumentException;
use PHPUnit\Framework\TestCase;
use Quill\Database\BigQueryDatabase;
use RuntimeException;

class BigQueryDatabaseTest extends TestCase
{
    public function testRowsMatchNodeShapesAndFieldOrder(): void
    {
        $utc = new DateTimeZone('UTC');
        $midnight = new DateTimeImmutable('2024-01-01 00:00:00', $utc);
        $withMicro = new DateTimeImmutable('2024-01-02 03:04:05.000001', $utc);

        $schema = [
            ['name' => 'seq', 'type' => 'INTEGER'],
            ['name' => 'amount', 'type' => 'NUMERIC'],
            ['name' => 'whole', 'type' => 'NUMERIC'],
            ['name' => 'bin', 'type' => 'BYTES'],
            ['name' => 'event_date', 'type' => 'DATE'],
            ['name' => 't_time', 'type' => 'TIME'],
            ['name' => 'created_dt', 'type' => 'DATETIME'],
            ['name' => 'created_at', 'type' => 'TIMESTAMP'],
            ['name' => 'place', 'type' => 'GEOGRAPHY'],
            ['name' => 'flag', 'type' => 'BOOLEAN'],
            ['name' => 'float_n', 'type' => 'FLOAT'],
            ['name' => 'doc', 'type' => 'JSON'],
        ];

        // Insert keys out of schema order. Fields must still follow the schema.
        $raw = [[
            'place' => 'POINT(-122.35 47.65)',
            'bin' => 'a',
            'amount' => '10.50',
            'whole' => '20.00',
            'created_at' => $midnight,
            'created_dt' => $midnight,
            'event_date' => $midnight,
            't_time' => $midnight,
            'seq' => 1,
            'flag' => true,
            'float_n' => 1.5,
            'doc' => '{"k":1}',
        ], [
            'amount' => '-1.2500',
            'whole' => '100.00',
            'bin' => 'e',
            'seq' => 4,
            'created_at' => $withMicro,
        ]];

        $result = BigQueryDatabase::formatResults($schema, $raw);
        $names = array_column($result['fields'], 'name');
        $oids = [];
        foreach ($result['fields'] as $field) {
            $oids[$field['name']] = $field['dataTypeID'];
        }

        $this->assertSame(
            ['seq', 'amount', 'whole', 'bin', 'event_date', 't_time', 'created_dt', 'created_at', 'place', 'flag', 'float_n', 'doc'],
            $names,
        );
        $this->assertSame(1082, $oids['event_date']);
        $this->assertSame(1083, $oids['t_time']);
        $this->assertSame(1114, $oids['created_dt']);
        $this->assertSame(1184, $oids['created_at']);
        $this->assertSame(23, $oids['seq']);
        $this->assertSame(700, $oids['float_n']);
        $this->assertSame(1043, $oids['amount']);
        $this->assertSame(1043, $oids['bin']);
        $this->assertSame(1043, $oids['place']);

        $this->assertSame([
            'seq' => 1,
            'amount' => '10.5',
            'whole' => '20',
            'bin' => ['type' => 'Buffer', 'data' => [97]],
            'event_date' => ['value' => '2024-01-01'],
            't_time' => ['value' => '00:00:00'],
            'created_dt' => ['value' => '2024-01-01T00:00:00'],
            'created_at' => ['value' => '2024-01-01T00:00:00.000Z'],
            'place' => ['value' => 'POINT(-122.35 47.65)'],
            'flag' => true,
            'float_n' => 1.5,
            'doc' => '{"k":1}',
        ], $result['rows'][0]);

        $this->assertSame('-1.25', $result['rows'][1]['amount']);
        $this->assertSame(
            ['value' => '2024-01-02T03:04:05.000001Z'],
            $result['rows'][1]['created_at'],
        );
        $this->assertNull($result['rows'][1]['event_date']);
    }

    public function testEmptyResultHasNoFields(): void
    {
        $this->assertSame(
            ['fields' => [], 'rows' => []],
            BigQueryDatabase::formatResults(
                [['name' => 'event_date', 'type' => 'DATE']],
                [],
            ),
        );
    }

    public function testFieldOrderWithoutSchemaFollowsRowInsertionOrder(): void
    {
        $rows = BigQueryDatabase::convertBigQueryRows([], [['b' => 1, 'a' => 'x']]);
        $fields = BigQueryDatabase::bigQueryFields([], $rows);
        $this->assertSame(['b', 'a'], array_column($fields, 'name'));
        $this->assertSame(23, $fields[0]['dataTypeID']);
        $this->assertSame(1043, $fields[1]['dataTypeID']);
    }

    public function testFirstNonNullCellSetsTheOid(): void
    {
        $schema = [['name' => 'event_date', 'type' => 'DATE']];
        $raw = [
            ['event_date' => null],
            ['event_date' => new DateTimeImmutable('2024-06-15 00:00:00', new DateTimeZone('UTC'))],
        ];
        $result = BigQueryDatabase::formatResults($schema, $raw);
        $this->assertSame(1082, $result['fields'][0]['dataTypeID']);
        $this->assertNull($result['rows'][0]['event_date']);
        $this->assertSame(['value' => '2024-06-15'], $result['rows'][1]['event_date']);
    }

    public function testRepeatedNullBecomesEmptyArrayAndRecordsFollowSchemaOrder(): void
    {
        $schema = [
            ['name' => 'tags', 'type' => 'STRING', 'mode' => 'REPEATED'],
            ['name' => 'nums', 'type' => 'INTEGER', 'mode' => 'REPEATED'],
            [
                'name' => 'doc',
                'type' => 'RECORD',
                'fields' => [
                    ['name' => 'n', 'type' => 'NUMERIC'],
                    ['name' => 'd', 'type' => 'DATE'],
                ],
            ],
        ];
        $raw = [[
            'tags' => null,
            'nums' => [5, 5.0],
            'doc' => [
                'd' => '2024-06-15',
                'n' => '1.00',
            ],
        ]];

        $result = BigQueryDatabase::formatResults($schema, $raw);
        $this->assertSame([
            'tags' => [],
            'nums' => [5, 5],
            'doc' => [
                'n' => '1',
                'd' => ['value' => '2024-06-15'],
            ],
        ], $result['rows'][0]);
        $this->assertSame(1043, $result['fields'][0]['dataTypeID']);
        // A repeated value is an array, so inferType stays at varchar.
        $this->assertSame(1043, $result['fields'][1]['dataTypeID']);
        $this->assertSame(1043, $result['fields'][2]['dataTypeID']);
    }

    public function testClockFractionsAndTimestampUtc(): void
    {
        $ny = new DateTimeImmutable('2024-01-01 00:00:00', new DateTimeZone('America/New_York'));
        $this->assertSame(['value' => '2024-01-01'], BigQueryDatabase::convertBigQueryCell($ny, 'DATE'));
        $this->assertSame(['value' => '00:00:00'], BigQueryDatabase::convertBigQueryCell($ny, 'TIME'));
        $this->assertSame(['value' => '2024-01-01T00:00:00'], BigQueryDatabase::convertBigQueryCell($ny, 'DATETIME'));
        $this->assertSame(
            ['value' => '2024-01-01T05:00:00.000Z'],
            BigQueryDatabase::convertBigQueryCell($ny, 'TIMESTAMP'),
        );

        $time = new DateTimeImmutable('2024-01-02 01:02:03.500000', new DateTimeZone('UTC'));
        $this->assertSame(['value' => '01:02:03.5'], BigQueryDatabase::convertBigQueryCell($time, 'TIME'));
        $dateTime = new DateTimeImmutable('2024-01-02 03:04:05.120000', new DateTimeZone('UTC'));
        $this->assertSame(
            ['value' => '2024-01-02T03:04:05.12'],
            BigQueryDatabase::convertBigQueryCell($dateTime, 'DATETIME'),
        );
        $this->assertSame(
            ['value' => '2024-01-02T00:00:00.123456Z'],
            BigQueryDatabase::convertBigQueryCell(
                new DateTimeImmutable('2024-01-02 00:00:00.123456', new DateTimeZone('UTC')),
                'TIMESTAMP',
            ),
        );
        $this->assertSame(
            ['value' => '2024-01-02T00:00:00.123Z'],
            BigQueryDatabase::convertBigQueryCell(
                new DateTimeImmutable('2024-01-02 00:00:00.123000', new DateTimeZone('UTC')),
                'TIMESTAMP',
            ),
        );
    }

    public function testNumbersBytesAndNumericStrings(): void
    {
        $this->assertSame(1, BigQueryDatabase::convertBigQueryCell(1, 'INTEGER'));
        $this->assertSame(2, BigQueryDatabase::convertBigQueryCell(2.0, 'INTEGER'));
        $this->assertSame(2, BigQueryDatabase::convertBigQueryCell(2.0, 'FLOAT'));
        $this->assertSame(1.5, BigQueryDatabase::convertBigQueryCell(1.5, 'FLOAT64'));
        $this->assertSame('10.5', BigQueryDatabase::convertBigQueryCell('10.50', 'NUMERIC'));
        $this->assertSame('20', BigQueryDatabase::convertBigQueryCell('20.00', 'BIGNUMERIC'));
        $this->assertSame('0', BigQueryDatabase::convertBigQueryCell('-0.000', 'NUMERIC'));
        $this->assertSame('0', BigQueryDatabase::convertBigQueryCell('-0', 'NUMERIC'));
        $this->assertSame('0.1', BigQueryDatabase::convertBigQueryCell('00.10', 'NUMERIC'));
        $this->assertSame('20', BigQueryDatabase::convertBigQueryCell(20, 'NUMERIC'));
        $this->assertSame('kept', BigQueryDatabase::convertBigQueryCell('kept', 'NUMERIC'));

        $tiny = '0.' . str_repeat('0', 38) . '5';
        $this->assertSame('0.' . str_repeat('0', 37) . '1', BigQueryDatabase::convertBigQueryCell($tiny, 'NUMERIC'));
        $nines = '0.' . str_repeat('9', 39);
        $this->assertSame('1', BigQueryDatabase::convertBigQueryCell($nines, 'BIGNUMERIC'));

        $this->assertSame(
            ['type' => 'Buffer', 'data' => [97]],
            BigQueryDatabase::convertBigQueryCell('a', 'BYTES'),
        );
        $this->assertSame(
            ['type' => 'Buffer', 'data' => [0, 255]],
            BigQueryDatabase::convertBigQueryCell("\x00\xff", 'BYTES'),
        );
        $this->assertSame(
            ['type' => 'Buffer', 'data' => [98]],
            BigQueryDatabase::convertBigQueryCell(new Bytes('b'), 'BYTES'),
        );
    }

    public function testInferTypeMatchesNodeOrder(): void
    {
        $this->assertSame(23, BigQueryDatabase::inferType(20));
        $this->assertSame(700, BigQueryDatabase::inferType(1.5));
        $this->assertSame(1043, BigQueryDatabase::inferType(true));
        $this->assertSame(1082, BigQueryDatabase::inferType(['value' => '2024-01-01']));
        $this->assertSame(1082, BigQueryDatabase::inferType(['value' => '01/08/2024']));
        $this->assertSame(1082, BigQueryDatabase::inferType(['value' => '01/08/24']));
        $this->assertSame(1114, BigQueryDatabase::inferType(['value' => '2024-01-01T00:00:00']));
        $this->assertSame(1114, BigQueryDatabase::inferType(['value' => '2024-01-01T00:00:00.5']));
        $this->assertSame(1184, BigQueryDatabase::inferType(['value' => '2024-01-01T00:00:00.000Z']));
        $this->assertSame(1083, BigQueryDatabase::inferType(['value' => '00:00:00']));
        $this->assertSame(1043, BigQueryDatabase::inferType(['value' => '01:02:03.5']));
        $this->assertSame(1043, BigQueryDatabase::inferType(['value' => 'POINT(0 0)']));
        $this->assertSame(1043, BigQueryDatabase::inferType(['type' => 'Buffer', 'data' => [97]]));
        $this->assertSame(1043, BigQueryDatabase::inferType([5, 5]));
        $this->assertSame(1043, BigQueryDatabase::inferType('10.5'));
        $this->assertSame(1082, BigQueryDatabase::inferType('2024-01-01'));
        $this->assertSame(1184, BigQueryDatabase::inferType('2024-01-01T00:00:00Z'));
    }

    public function testFormatConfig(): void
    {
        $credentials = [
            'type' => 'service_account',
            'project_id' => 'proj-1',
            'private_key' => "-----BEGIN PRIVATE KEY-----\nabc\n-----END PRIVATE KEY-----\n",
            'client_email' => 'a@b.c',
        ];
        $config = BigQueryDatabase::formatConfig('  analytics  ' . json_encode($credentials));
        $this->assertSame('analytics', $config['datasetName']);
        $this->assertSame('proj-1', $config['projectId']);
        $this->assertSame($credentials, $config['credentials']);
        $this->assertSame(['datasetName', 'projectId', 'credentials'], array_keys($config));

        $emptyDataset = BigQueryDatabase::formatConfig(json_encode($credentials));
        $this->assertSame('', $emptyDataset['datasetName']);
        $this->assertSame('proj-1', $emptyDataset['projectId']);
    }

    public function testFormatConfigRejectsMissingJson(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('No JSON data found');
        BigQueryDatabase::formatConfig('analytics-only');
    }

    public function testFormatConfigRejectsInvalidJson(): void
    {
        $this->expectException(InvalidArgumentException::class);
        $this->expectExceptionMessage('failed to parse JSON string');
        BigQueryDatabase::formatConfig('ds{');
    }

    public function testFormatConfigRequiresProjectAndKey(): void
    {
        try {
            BigQueryDatabase::formatConfig('ds{"private_key":"k"}');
            $this->fail('missing project_id should throw');
        } catch (InvalidArgumentException $e) {
            $this->assertStringContainsString('Required fields are missing', $e->getMessage());
        }

        try {
            BigQueryDatabase::formatConfig('ds{"project_id":"p"}');
            $this->fail('missing private_key should throw');
        } catch (InvalidArgumentException $e) {
            $this->assertStringContainsString('Required fields are missing', $e->getMessage());
        }

        try {
            BigQueryDatabase::formatConfig('ds{"project_id":"","private_key":"k"}');
            $this->fail('empty project_id should throw');
        } catch (InvalidArgumentException $e) {
            $this->assertStringContainsString('Required fields are missing', $e->getMessage());
        }

        try {
            BigQueryDatabase::formatConfig('ds{"project_id":1,"private_key":"k"}');
            $this->fail('non-string project_id should throw');
        } catch (InvalidArgumentException $e) {
            $this->assertStringContainsString('Required fields are missing', $e->getMessage());
        }
    }

    public function testConnectThrowsWhenPackageMissing(): void
    {
        if (class_exists(BigQueryClient::class)) {
            $this->markTestSkipped('google/cloud-bigquery is installed');
        }

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessage('google/cloud-bigquery');
        new BigQueryDatabase()->connect([
            'datasetName' => 'analytics',
            'projectId' => 'proj-1',
            'credentials' => ['project_id' => 'proj-1', 'private_key' => 'k'],
        ]);
    }

    public function testCatalogSqlAndRowShapes(): void
    {
        $tablesSql = BigQueryDatabase::tablesSql('analytics');
        $this->assertStringContainsString('SELECT table_name FROM analytics.INFORMATION_SCHEMA.TABLES', $tablesSql);
        $this->assertStringContainsString("table_type = 'BASE TABLE'", $tablesSql);
        $this->assertStringContainsString("table_type = 'VIEW'", $tablesSql);
        $this->assertStringContainsString("table_type = 'MATERIALIZED VIEW'", $tablesSql);

        $this->assertSame(
            "SELECT column_name FROM analytics.INFORMATION_SCHEMA.COLUMNS WHERE table_name = 'events'",
            BigQueryDatabase::columnsSql('analytics', 'events'),
        );

        $infoSql = BigQueryDatabase::columnInfoSql('analytics', 'events');
        $this->assertStringContainsString('column_name AS columnName', $infoSql);
        $this->assertStringContainsString('data_type AS dataType', $infoSql);
        $this->assertStringContainsString('FROM analytics.INFORMATION_SCHEMA.COLUMNS', $infoSql);
        $this->assertStringContainsString("table_name = 'events'", $infoSql);
        $this->assertStringContainsString('ORDER BY ordinal_position', $infoSql);

        $exact = BigQueryDatabase::foreignKeysSql('analytics', 'companies', 'id');
        $this->assertStringContainsString("table_name != 'companies'", $exact);
        $this->assertStringContainsString("column_name = 'id'", $exact);
        $this->assertStringContainsString("column_name = 'company_id'", $exact);
        $this->assertStringContainsString("column_name = 'companyId'", $exact);

        $fallback = BigQueryDatabase::foreignKeysFallbackSql('analytics', 'orders', 'id');
        $this->assertStringContainsString("column_name LIKE 'order%'", $fallback);
        $this->assertStringContainsString("column_name LIKE '%_id'", $fallback);
        $this->assertStringContainsString("column_name LIKE '%Id'", $fallback);
        $this->assertStringContainsString("column_name LIKE '%_id'", $fallback);

        $this->assertSame(
            [['tableName' => 'events', 'schemaName' => 'analytics']],
            BigQueryDatabase::tablesFromRows([['table_name' => 'events']], 'analytics'),
        );
        $this->assertSame(
            ['user_id', 'order_id'],
            BigQueryDatabase::reduceForeignKeys(['id', '_id_', 'user_id', 'user_id', 'order_id'], true),
        );
        $this->assertSame(['id', 'user_id'], BigQueryDatabase::reduceForeignKeys(['id', 'user_id', 'id'], false));

        $info = BigQueryDatabase::tableColumnInfo('analytics', 'events', [
            ['columnName' => 'id', 'dataType' => 'INTEGER'],
            ['columnName' => 'event_date', 'dataType' => 'DATE'],
            ['columnName' => 'name', 'dataType' => 'STRING'],
            ['columnName' => 'ok', 'dataType' => 'bool'],
            ['columnName' => 'ts', 'dataType' => 'TIMESTAMP'],
            ['columnName' => 'ratio', 'dataType' => 'FLOAT'],
        ]);
        $this->assertSame([
            'tableName' => 'analytics.events',
            'displayName' => 'analytics.events',
            'columns' => [
                ['columnName' => 'id', 'displayName' => 'id', 'dataTypeID' => 23, 'fieldType' => 'INTEGER'],
                ['columnName' => 'event_date', 'displayName' => 'event_date', 'dataTypeID' => 1082, 'fieldType' => 'DATE'],
                ['columnName' => 'name', 'displayName' => 'name', 'dataTypeID' => 1043, 'fieldType' => 'STRING'],
                ['columnName' => 'ok', 'displayName' => 'ok', 'dataTypeID' => 16, 'fieldType' => 'bool'],
                ['columnName' => 'ts', 'displayName' => 'ts', 'dataTypeID' => 1114, 'fieldType' => 'TIMESTAMP'],
                ['columnName' => 'ratio', 'displayName' => 'ratio', 'dataTypeID' => 700, 'fieldType' => 'FLOAT'],
            ],
        ], $info);
        $this->assertSame(1043, BigQueryDatabase::catalogTypeToOid('INT64'));
        $this->assertSame(1043, BigQueryDatabase::catalogTypeToOid('nope'));
    }
}
