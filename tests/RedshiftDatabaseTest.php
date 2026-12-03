<?php

declare(strict_types=1);

namespace Quill\Tests;

use PHPUnit\Framework\TestCase;
use Quill\Database\ConnectionFactory;
use Quill\Database\RedshiftDatabase;

class RedshiftDatabaseTest extends TestCase
{
    public function testRedshiftTypeMap(): void
    {
        $cases = [
            ['bigint', 20],
            ['int8', 20],
            ['boolean', 16],
            ['bool', 16],
            ['character', 1042],
            ['char', 1042],
            ['bpchar', 1042],
            ['character varying', 1043],
            ['varchar', 1043],
            ['date', 1082],
            ['double precision', 701],
            ['float8', 701],
            ['real', 700],
            ['float4', 700],
            ['integer', 23],
            ['int', 23],
            ['int4', 23],
            ['smallint', 21],
            ['int2', 21],
            ['numeric', 1700],
            ['decimal', 1700],
            ['timestamp without time zone', 1114],
            ['timestamp', 1114],
            ['timestamp with time zone', 1184],
            ['timestamptz', 1184],
            ['time without time zone', 1083],
            ['time', 1083],
            ['time with time zone', 1266],
            ['timetz', 1266],
            ['varbyte', 17],
            ['binary', 17],
            ['geometry', 25],
            ['geography', 25],
            ['super', 114],
            ['hllsketch', 17],
            ['BOOLEAN', 16],
            ['SUPER', 114],
            ['Character Varying', 1043],
            ['nope', 1043],
            ['custom_type', 1043],
            ['', 1043],
        ];

        $seen = [];
        foreach ($cases as [$dataType, $oid]) {
            $this->assertSame($oid, RedshiftDatabase::catalogTypeToOid($dataType), $dataType);
            $lower = strtolower($dataType);
            if (array_key_exists($lower, RedshiftDatabase::REDSHIFT_TYPE_MAP)) {
                $seen[$lower] = $oid;
            }
        }
        foreach (RedshiftDatabase::REDSHIFT_TYPE_MAP as $dataType => $oid) {
            $this->assertArrayHasKey($dataType, $seen, "REDSHIFT_TYPE_MAP entry {$dataType} is not covered");
            $this->assertSame($oid, $seen[$dataType], "REDSHIFT_TYPE_MAP[{$dataType}]");
        }
        $this->assertCount(count(RedshiftDatabase::REDSHIFT_TYPE_MAP), $seen);
    }

    public function testFormatConfigMatchesPostgres(): void
    {
        $connectionString = 'postgresql://user:password@example.redshift.amazonaws.com:5439/dev';
        $got = RedshiftDatabase::formatConfig($connectionString);
        $want = ConnectionFactory::formatPostgresConfig($connectionString);
        $this->assertSame($want, $got);
        $this->assertSame(
            ['host', 'user', 'password', 'database', 'port', 'options'],
            array_keys($got),
        );
        $this->assertSame('example.redshift.amazonaws.com', $got['host']);
        $this->assertSame('user', $got['user']);
        $this->assertSame('password', $got['password']);
        $this->assertSame('dev', $got['database']);
        $this->assertSame(5439, $got['port']);
        $this->assertSame([], $got['options']);

        $encoded = 'postgresql://us%20er:p%40ss@example.redshift.amazonaws.com:5439/dev%2Fdb?sslmode=require';
        $this->assertSame(
            ConnectionFactory::formatPostgresConfig($encoded),
            RedshiftDatabase::formatConfig($encoded),
        );
        $decoded = RedshiftDatabase::formatConfig($encoded);
        $this->assertSame('us er', $decoded['user']);
        $this->assertSame('p@ss', $decoded['password']);
        $this->assertSame('dev/db', $decoded['database']);
        $this->assertSame(['sslmode' => 'require'], $decoded['options']);
    }

    public function testRedshiftSql(): void
    {
        $schemas = RedshiftDatabase::SCHEMAS_SQL;
        $this->assertStringContainsString('FROM svv_all_schemas', $schemas);
        $this->assertStringContainsString('database_name = current_database()', $schemas);
        $this->assertStringContainsString("schema_name NOT LIKE 'pg\\_%'", $schemas);
        $this->assertStringContainsString("schema_name <> 'information_schema'", $schemas);
        $this->assertStringContainsString('ORDER BY schema_name', $schemas);

        $tables = RedshiftDatabase::tablesSql('public');
        $this->assertStringContainsString('svv_all_tables', $tables);
        $this->assertStringContainsString("schema_name = 'public'", $tables);
        $this->assertStringNotContainsString('information_schema', $tables);
        $analytics = RedshiftDatabase::tablesSql('analytics');
        $this->assertStringContainsString("schema_name = 'analytics'", $analytics);

        $columns = RedshiftDatabase::columnsSql('public', 'events');
        $this->assertStringContainsString('FROM svv_columns', $columns);
        $this->assertStringContainsString("table_schema = 'public'", $columns);
        $this->assertStringContainsString("table_name = 'events'", $columns);
        $this->assertStringContainsString('ORDER BY ordinal_position', $columns);

        $info = RedshiftDatabase::columnInfoSql('public', 'events');
        $this->assertStringContainsString('SELECT column_name, data_type, ordinal_position', $info);
        $this->assertStringContainsString('FROM svv_columns', $info);
        $this->assertStringContainsString("table_schema = 'public'", $info);
        $this->assertStringContainsString("table_name = 'events'", $info);
        $this->assertStringContainsString('ORDER BY ordinal_position', $info);
    }

    public function testRedshiftSchemaAndTableRows(): void
    {
        $tables = RedshiftDatabase::tablesFromRows([
            ['schema_name' => 'public', 'table_name' => 'events'],
        ]);
        $this->assertSame([
            ['tableName' => 'events', 'schemaName' => 'public'],
        ], $tables);
        $this->assertSame(['tableName', 'schemaName'], array_keys($tables[0]));
    }

    public function testRedshiftTableColumnInfo(): void
    {
        $got = RedshiftDatabase::tableColumnInfo('public', 'events', [
            ['column_name' => 'id', 'data_type' => 'bigint'],
            ['column_name' => 'payload', 'data_type' => 'SUPER'],
            ['column_name' => 'unknown', 'data_type' => 'custom_type'],
        ]);
        $want = [
            'tableName' => 'public.events',
            'displayName' => 'public.events',
            'columns' => [
                ['columnName' => 'id', 'displayName' => 'id', 'dataTypeID' => 20, 'fieldType' => 'bigint'],
                ['columnName' => 'payload', 'displayName' => 'payload', 'dataTypeID' => 114, 'fieldType' => 'SUPER'],
                ['columnName' => 'unknown', 'displayName' => 'unknown', 'dataTypeID' => 1043, 'fieldType' => 'custom_type'],
            ],
        ];
        $this->assertSame($want, $got);

        $text = json_encode($got);
        foreach (['tableName', 'displayName', 'columns', 'columnName', 'dataTypeID', 'fieldType'] as $key) {
            $this->assertStringContainsString('"' . $key . '"', $text);
        }
        $this->assertStringNotContainsString('table_name', $text);
        $this->assertStringNotContainsString('schema_name', $text);
        $this->assertStringNotContainsString('column_name', $text);

        $nilType = RedshiftDatabase::tableColumnInfo('public', 'events', [
            ['column_name' => 'mystery', 'data_type' => null],
        ]);
        $this->assertSame(1043, $nilType['columns'][0]['dataTypeID']);
        $this->assertSame('', $nilType['columns'][0]['fieldType']);
    }

    public function testGetForeignKeysUsesPostgresSql(): void
    {
        $sql = RedshiftDatabase::foreignKeysSql('public', 'events', 'id');
        $this->assertStringContainsString('information_schema.columns', $sql);
        $this->assertStringContainsString("table_schema = 'public'", $sql);
        $this->assertStringContainsString("table_name != 'events'", $sql);
        $this->assertStringContainsString("column_name = 'id'", $sql);
        $this->assertStringContainsString("column_name = 'event_id'", $sql);
        $this->assertStringContainsString("column_name = 'eventId'", $sql);

        $fallback = RedshiftDatabase::foreignKeysFallbackSql('public', 'events', 'id');
        $this->assertStringContainsString('information_schema.columns', $fallback);
        $this->assertStringContainsString("column_name like 'events%'", $fallback);
        $this->assertStringContainsString("column_name like '%\\_id'", $fallback);
        $this->assertStringContainsString("column_name like '%Id'", $fallback);
        $this->assertStringContainsString("column_name like '%\\_id'", $fallback);
    }

    public function testNodePostgresValueMatchesNode(): void
    {
        $cases = [
            [2, 20, '"2"'],
            [9007199254740993, 20, '"9007199254740993"'],
            [2, 23, '2'],
            [1, 21, '1'],
            ['20.00', 1700, '"20.00"'],
            ['infinity', 1114, '"infinity"'],
        ];
        foreach ($cases as [$value, $oid, $want]) {
            $this->assertSame($want, json_encode(RedshiftDatabase::nodePostgresValue($value, $oid)));
        }
    }

    public function testParsePostgresIntervalMatchesNode(): void
    {
        $cases = [
            ['1 day', '{"days":1}'],
            ['2 days', '{"days":2}'],
            ['1 year 2 mons', '{"years":1,"months":2}'],
            ['-1 years -2 mons', '{"years":-1,"months":-2}'],
            ['1 year -2 mons', '{"years":1,"months":-2}'],
            ['00:00:00', '{}'],
            ['1 day 01:02:03.5', '{"days":1,"hours":1,"minutes":2,"seconds":3,"milliseconds":500}'],
            ['-1 days -02:00:00.25', '{"days":-1,"hours":-2,"milliseconds":-250}'],
            ['-00:00:01.5', '{"seconds":-1,"milliseconds":-500}'],
            ['00:00:00.000001', '{"milliseconds":0.001}'],
            ['100:00:00', '{"hours":100}'],
        ];
        foreach ($cases as [$raw, $want]) {
            $this->assertSame($want, json_encode(RedshiftDatabase::nodePostgresValue($raw, 1186)), $raw);
        }
    }

    public function testInt8ArrayStaysText(): void
    {
        $this->assertSame('["1",null,"2"]', json_encode(RedshiftDatabase::parsePostgresArray('{1,NULL,2}', 1016)));
        $this->assertSame('[1,2]', json_encode(RedshiftDatabase::parsePostgresArray('{1,2}', 1007)));
    }

    public function testBinaryValuesUseNodeBuffer(): void
    {
        $this->assertSame(
            ['type' => 'Buffer', 'data' => [0, 1]],
            RedshiftDatabase::decodeValue('\\x0001', 17),
        );
        $this->assertSame(
            ['type' => 'Buffer', 'data' => []],
            RedshiftDatabase::decodeValue('\\x', 17),
        );
        $this->assertSame(
            ['type' => 'Buffer', 'data' => [255]],
            RedshiftDatabase::decodeValue('\\377', 17),
        );
    }

}
