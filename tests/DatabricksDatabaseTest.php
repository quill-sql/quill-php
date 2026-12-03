<?php

declare(strict_types=1);

namespace Quill\Tests;

use PHPUnit\Framework\TestCase;
use Quill\Database\DatabricksDatabase;

class DatabricksDatabaseTest extends TestCase
{
    public function testFormatConfigParsesNodeUrlShape(): void
    {
        $got = DatabricksDatabase::formatConfig(
            'databricks://token:dapi123@adb-1.azuredatabricks.net/sql/1.0/warehouses/abc?catalog=main',
        );
        $this->assertSame([
            'host' => 'adb-1.azuredatabricks.net',
            'path' => '/sql/1.0/warehouses/abc',
            'token' => 'dapi123',
            'catalog' => 'main',
        ], $got);
    }

    public function testFormatConfigOmitsCatalogWhenAbsent(): void
    {
        $got = DatabricksDatabase::formatConfig(
            'databricks://token:dapi%2F1@host.cloud.databricks.com/sql/1.0/warehouses/abc',
        );
        $this->assertSame([
            'host' => 'host.cloud.databricks.com',
            'path' => '/sql/1.0/warehouses/abc',
            'token' => 'dapi/1',
        ], $got);
        $this->assertArrayNotHasKey('catalog', $got);

        foreach ([
            'databricks://token:t@host/sql/1.0/warehouses/abc?catalog=',
            'databricks://token:t@host/sql/1.0/warehouses/abc?catalog=%20%20',
        ] as $raw) {
            $blank = DatabricksDatabase::formatConfig($raw);
            $this->assertArrayNotHasKey('catalog', $blank, $raw);
            $this->assertSame('t', $blank['token']);
            $this->assertSame('host', $blank['host']);
            $this->assertSame('/sql/1.0/warehouses/abc', $blank['path']);
        }
    }

    public function testConnectIsLazyAndCatalogIsOptional(): void
    {
        $db = new DatabricksDatabase();
        $db->connect([
            'host' => 'h',
            'path' => '/sql/1.0/warehouses/abc',
            'token' => 't',
            'catalog' => 'main',
        ]);
        $withCatalog = $db->clientConfig();
        $this->assertSame('abc', $withCatalog['warehouse_id']);
        $this->assertSame('main', $withCatalog['catalog']);

        $body = DatabricksDatabase::statementBody('SELECT 1', $withCatalog);
        $this->assertSame('SELECT 1', $body['statement']);
        $this->assertSame('abc', $body['warehouse_id']);
        $this->assertSame('main', $body['catalog']);
        $this->assertSame('50s', $body['wait_timeout']);
        $this->assertSame('INLINE', $body['disposition']);
        $this->assertSame('JSON_ARRAY', $body['format']);

        $without = DatabricksDatabase::statementBody('SELECT 1', [
            'warehouse_id' => 'abc',
        ]);
        $this->assertArrayNotHasKey('catalog', $without);

        $db->connect([
            'host' => 'h',
            'path' => '/sql/1.0/warehouses/abc',
            'token' => 't',
            'catalog' => '   ',
        ]);
        $blank = $db->clientConfig();
        $this->assertArrayNotHasKey('catalog', $blank);
        $this->assertArrayNotHasKey(
            'catalog',
            DatabricksDatabase::statementBody('SELECT 1', $blank),
        );

        $db->disconnect();
        $db->disconnect();
        new DatabricksDatabase()->disconnect();
    }

    public function testTypeCodeToOid(): void
    {
        $cases = [
            ['boolean', 16],
            ['tinyint', 21],
            ['smallint', 21],
            ['int', 23],
            ['bigint', 20],
            ['float', 700],
            ['double', 701],
            ['string', 25],
            ['timestamp', 1114],
            ['binary', 17],
            ['array', 2277],
            ['map', 3802],
            ['struct', 3802],
            ['decimal', 1700],
            ['decimal(10,2)', 1700],
            ['array<string>', 2277],
            ['date', 1082],
            ['varchar', 1043],
            ['char', 1042],
            ['interval_year_month', 1186],
            ['interval_day_time', 1186],
            ['STRING_TYPE', 25],
            [3, 23],
            ['something_new', 1043],
            [null, 3802],
            ['INT', 23],
            ['BIGINT', 20],
            ['STRING', 25],
            ['FLOAT', 700],
            ['DOUBLE', 701],
            ['DECIMAL', 1700],
            ['TIMESTAMP', 1114],
            ['DATE', 1082],
            ['BINARY', 17],
            ['ARRAY', 2277],
            ['INTERVAL_YEAR_MONTH', 1186],
            ['USER_DEFINED', 3802],
            ['NULL', 1043],
            ['', 3802],
            [99, 1043],
            // Statement Execution API type_name spellings.
            ['LONG', 20],
            ['BYTE', 21],
            ['SHORT', 21],
            ['USER_DEFINED_TYPE', 3802],
            ['INTERVAL', 1186],
            ['TIMESTAMP_NTZ', 1114],
        ];
        foreach ($cases as $case) {
            $this->assertSame(
                $case[1],
                DatabricksDatabase::typeCodeToOid($case[0]),
                'typeCodeToOid(' . var_export($case[0], true) . ')',
            );
        }
    }

    public function testDataTypeToOid(): void
    {
        $cases = [
            ['STRING', 1043],
            ['string', 1043],
            ['ARRAY<STRING>', 2277],
            ['ARRAY<INT>', 2277],
            ['DECIMAL(18,2)', 1700],
            ['DECIMAL(10,2)', 1700],
            ['TIMESTAMP_NTZ', 1114],
            ['GEOGRAPHY', 1043],
            ['INT', 23],
            ['FLOAT', 701],
            ['  decimal(10, 2)', 1700],
        ];
        foreach ($cases as $case) {
            $this->assertSame(
                $case[1],
                DatabricksDatabase::catalogTypeToOid($case[0]),
                'catalogTypeToOid(' . var_export($case[0], true) . ')',
            );
        }
        $this->assertSame(25, DatabricksDatabase::typeCodeToOid('STRING'));
        $this->assertSame(700, DatabricksDatabase::typeCodeToOid('FLOAT'));
    }

    public function testNodeValueDatesAndWholeNumbers(): void
    {
        // the Statement Execution API returns temporal cells as text
        $row = [
            'event_date' => DatabricksDatabase::nodeValue('2024-01-01', 'date'),
            'created_at' => DatabricksDatabase::nodeValue('2024-06-15T12:30:00Z', 'timestamp'),
            'created_offset' => DatabricksDatabase::nodeValue('2024-06-15 14:30:00+02:00', 'timestamp'),
            'ts_ntz' => DatabricksDatabase::nodeValue('2024-06-15 12:30:00.456', 'timestamp_ntz'),
            'amount' => DatabricksDatabase::nodeValue('20.00', 'decimal'),
        ];
        $this->assertSame([
            'event_date' => '2024-01-01T00:00:00.000Z',
            'created_at' => '2024-06-15T12:30:00.000Z',
            'created_offset' => '2024-06-15T12:30:00.000Z',
            'ts_ntz' => '2024-06-15T12:30:00.456Z',
            'amount' => 20,
        ], $row);
        $this->assertSame('20', json_encode($row['amount']));

        $negative = DatabricksDatabase::nodeValue('-1.25', 'DECIMAL(10,2)');
        $this->assertIsFloat($negative);
        $this->assertSame('-1.25', json_encode($negative));

        $this->assertSame(1, DatabricksDatabase::nodeValue(1, 'tinyint'));
        $this->assertSame(1, DatabricksDatabase::nodeValue(1, 'INT'));
        $this->assertSame(2, DatabricksDatabase::nodeValue(2.0, 'FLOAT'));
        $this->assertSame(1.5, DatabricksDatabase::nodeValue(1.5, 'DOUBLE'));
        $this->assertSame(true, DatabricksDatabase::nodeValue(true, 'BOOLEAN'));
        $this->assertNull(DatabricksDatabase::nodeValue(null, 'decimal'));
        $this->assertSame(
            '2024-06-15T12:30:00.456Z',
            DatabricksDatabase::nodeValue('2024-06-15 12:30:00.456', 'TIMESTAMP_NTZ'),
        );
    }

    public function testNodeValueBinary(): void
    {
        // PHP strings are not a distinct byte type, so nested BINARY fields are
        // named on the type text. A bare struct leaves text strings as strings.
        $got = [
            [
                'bin' => DatabricksDatabase::nodeValue('a', 'binary'),
                'payload' => DatabricksDatabase::nodeValue(
                    [
                        'raw' => 'b',
                        'items' => ['c', null],
                    ],
                    'STRUCT<raw:BINARY,items:ARRAY<BINARY>>',
                ),
            ],
            [
                'bin' => DatabricksDatabase::nodeValue("\x00\xff", 'BINARY'),
                'payload' => DatabricksDatabase::nodeValue(null, 'struct'),
            ],
            [
                'bin' => DatabricksDatabase::nodeValue(null, 'binary'),
                'payload' => DatabricksDatabase::nodeValue(
                    ['raw' => null, 'items' => []],
                    'STRUCT',
                ),
            ],
        ];
        $want = [
            [
                'bin' => ['type' => 'Buffer', 'data' => [97]],
                'payload' => [
                    'raw' => ['type' => 'Buffer', 'data' => [98]],
                    'items' => [
                        ['type' => 'Buffer', 'data' => [99]],
                        null,
                    ],
                ],
            ],
            [
                'bin' => ['type' => 'Buffer', 'data' => [0, 255]],
                'payload' => null,
            ],
            [
                'bin' => null,
                'payload' => ['raw' => null, 'items' => []],
            ],
        ];
        $this->assertSame($want, $got);
        $this->assertNotFalse(json_encode($got));
    }

    public function testRowsFromStatementCoercesStringCells(): void
    {
        $result = DatabricksDatabase::rowsFromStatement([
            'manifest' => [
                'schema' => [
                    'columns' => [
                        ['name' => 'id', 'type_name' => 'BIGINT'],
                        ['name' => 'amount', 'type_name' => 'DECIMAL', 'type_text' => 'DECIMAL(10,2)'],
                        ['name' => 'day', 'type_name' => 'DATE'],
                        ['name' => 'tags', 'type_name' => 'ARRAY', 'type_text' => 'ARRAY<STRING>'],
                        ['name' => 'label', 'type_name' => 'STRING'],
                        ['name' => 'score', 'type_name' => 'FLOAT'],
                    ],
                ],
            ],
            'result' => [
                'data_array' => [
                    ['1', '9.50', '2024-01-02', '["a"]', 'hello', '2.0'],
                    ['2', null, null, null, null, null],
                ],
            ],
        ]);

        $this->assertSame([
            ['name' => 'id', 'dataTypeID' => 20],
            ['name' => 'amount', 'dataTypeID' => 1700],
            ['name' => 'day', 'dataTypeID' => 1082],
            ['name' => 'tags', 'dataTypeID' => 2277],
            ['name' => 'label', 'dataTypeID' => 25],
            ['name' => 'score', 'dataTypeID' => 700],
        ], $result['fields']);
        $this->assertSame([
            [
                'id' => 1,
                'amount' => 9.5,
                'day' => '2024-01-02T00:00:00.000Z',
                'tags' => ['a'],
                'label' => 'hello',
                'score' => 2,
            ],
            [
                'id' => 2,
                'amount' => null,
                'day' => null,
                'tags' => null,
                'label' => null,
                'score' => null,
            ],
        ], $result['rows']);
        $this->assertSame('20', json_encode(DatabricksDatabase::nodeValue('20.00', 'decimal')));
    }

    public function testRowsFromStatementBinary(): void
    {
        $payload = json_encode([
            'raw' => base64_encode('b'),
            'items' => [base64_encode('c'), null],
        ]);
        $result = DatabricksDatabase::rowsFromStatement([
            'manifest' => [
                'schema' => [
                    'columns' => [
                        ['name' => 'bin', 'type_name' => 'BINARY'],
                        [
                            'name' => 'payload',
                            'type_name' => 'STRUCT',
                            'type_text' => 'STRUCT<raw:BINARY,items:ARRAY<BINARY>>',
                        ],
                    ],
                ],
            ],
            'result' => [
                'data_array' => [
                    [base64_encode('a'), $payload],
                    [base64_encode("\x00\xff"), null],
                    [null, json_encode(['raw' => null, 'items' => []])],
                ],
            ],
        ]);

        $this->assertSame(17, $result['fields'][0]['dataTypeID']);
        $this->assertSame(3802, $result['fields'][1]['dataTypeID']);
        $this->assertSame([
            [
                'bin' => ['type' => 'Buffer', 'data' => [97]],
                'payload' => [
                    'raw' => ['type' => 'Buffer', 'data' => [98]],
                    'items' => [
                        ['type' => 'Buffer', 'data' => [99]],
                        null,
                    ],
                ],
            ],
            [
                'bin' => ['type' => 'Buffer', 'data' => [0, 255]],
                'payload' => null,
            ],
            [
                'bin' => null,
                'payload' => ['raw' => null, 'items' => []],
            ],
        ], $result['rows']);
        $this->assertNotFalse(json_encode($result['rows']));
    }

    public function testRowsFromStatementEmptyResult(): void
    {
        $this->assertSame(
            ['fields' => [], 'rows' => []],
            DatabricksDatabase::rowsFromStatement([
                'manifest' => ['schema' => ['columns' => []]],
            ]),
        );
    }

    public function testGetForeignKeys(): void
    {
        $keys = new DatabricksDatabase()->getForeignKeys('s', 't', 'id');
        $this->assertSame([], $keys);
    }

    public function testSchemasSql(): void
    {
        $sql = DatabricksDatabase::schemasSql();
        $this->assertStringContainsString('system.information_schema.schemata', $sql);
        $this->assertStringContainsString('schema_name != "information_schema"', $sql);
    }

    public function testTablesBySchemaIncludesCatalogName(): void
    {
        $sql = DatabricksDatabase::tablesSql('sales');
        $this->assertStringContainsString('system.information_schema.tables', $sql);
        $this->assertStringContainsString('table_catalog as catalogName', $sql);
        $this->assertStringContainsString("table_schema = 'sales'", $sql);

        $this->assertSame(
            [['tableName' => 'orders', 'schemaName' => 'sales', 'catalogName' => 'main']],
            DatabricksDatabase::tablesFromRows([
                ['tableName' => 'orders', 'schemaName' => 'sales', 'catalogName' => 'main'],
            ]),
        );
    }

    public function testColumnsByTableReadsColumnName(): void
    {
        $sql = DatabricksDatabase::columnsSql('sales', 'orders');
        $this->assertStringContainsString('column_name as columnName', $sql);
        $this->assertStringContainsString('ORDER BY ordinal_position', $sql);
    }

    public function testColumnInfoMapsEachColumn(): void
    {
        $sql = DatabricksDatabase::columnInfoSql('sales', 'orders');
        $this->assertStringContainsString("table_schema = 'sales'", $sql);
        $this->assertStringContainsString("table_name = 'orders'", $sql);
        $this->assertStringContainsString('column_name as columnName', $sql);
        $this->assertStringContainsString('data_type as dataType', $sql);

        $got = DatabricksDatabase::tableColumnInfo('sales', 'orders', [
            ['columnName' => 'id', 'dataType' => 'BIGINT'],
            ['columnName' => 'total', 'dataType' => 'DECIMAL(18,2)'],
            ['columnName' => 'tags', 'dataType' => 'ARRAY<STRING>'],
            ['columnName' => 'created', 'dataType' => 'TIMESTAMP'],
            ['columnName' => 'label', 'dataType' => 'STRING'],
            ['columnName' => 'score', 'dataType' => 'FLOAT'],
            ['columnName' => 'qty', 'dataType' => 'INT'],
            ['columnName' => 'price', 'dataType' => 'DECIMAL(10,2)'],
            ['columnName' => 'flags', 'dataType' => 'ARRAY<INT>'],
        ]);

        $this->assertSame([
            'tableName' => 'sales.orders',
            'displayName' => 'sales.orders',
            'columns' => [
                ['columnName' => 'id', 'displayName' => 'id', 'dataTypeID' => 20, 'fieldType' => 'BIGINT'],
                ['columnName' => 'total', 'displayName' => 'total', 'dataTypeID' => 1700, 'fieldType' => 'DECIMAL(18,2)'],
                ['columnName' => 'tags', 'displayName' => 'tags', 'dataTypeID' => 2277, 'fieldType' => 'ARRAY<STRING>'],
                ['columnName' => 'created', 'displayName' => 'created', 'dataTypeID' => 1114, 'fieldType' => 'TIMESTAMP'],
                ['columnName' => 'label', 'displayName' => 'label', 'dataTypeID' => 1043, 'fieldType' => 'STRING'],
                ['columnName' => 'score', 'displayName' => 'score', 'dataTypeID' => 701, 'fieldType' => 'FLOAT'],
                ['columnName' => 'qty', 'displayName' => 'qty', 'dataTypeID' => 23, 'fieldType' => 'INT'],
                ['columnName' => 'price', 'displayName' => 'price', 'dataTypeID' => 1700, 'fieldType' => 'DECIMAL(10,2)'],
                ['columnName' => 'flags', 'displayName' => 'flags', 'dataTypeID' => 2277, 'fieldType' => 'ARRAY<INT>'],
            ],
        ], $got);
    }
}
