<?php

declare(strict_types=1);

namespace Quill\Tests;

use PHPUnit\Framework\TestCase;
use Quill\Database\PostgreSQLDatabase;

class PostgreSQLDatabaseTest extends TestCase
{
    public function testNodePostgresValueMatchesNode(): void
    {
        $cases = [
            ['int8', 2, 20, '"2"'],
            ['int8 above max safe integer', 9007199254740993, 20, '"9007199254740993"'],
            ['int4 stays a number', 2, 23, '2'],
            ['int2 stays a number', 1, 21, '1'],
            ['numeric text', '20.00', 1700, '"20.00"'],
            ['infinity stays text', 'infinity', 1114, '"infinity"'],
        ];
        foreach ($cases as [$name, $value, $oid, $want]) {
            $encoded = json_encode(PostgreSQLDatabase::nodePostgresValue($value, $oid));
            $this->assertSame($want, $encoded, $name);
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
            $this->assertSame($want, json_encode(PostgreSQLDatabase::nodePostgresValue($raw, 1186)), $raw);
        }
    }

    public function testInt8ArrayStaysText(): void
    {
        $this->assertSame(
            '["1",null,"2"]',
            json_encode(PostgreSQLDatabase::parsePostgresArray('{1,NULL,2}', 1016)),
        );
        $this->assertSame(
            '[1,2]',
            json_encode(PostgreSQLDatabase::parsePostgresArray('{1,2}', 1007)),
        );
    }

    public function testDecodeValueCoercesPdoStrings(): void
    {
        $this->assertSame('2', PostgreSQLDatabase::decodeValue('2', 20));
        $this->assertSame('9007199254740993', PostgreSQLDatabase::decodeValue('9007199254740993', 20));
        $this->assertSame(2, PostgreSQLDatabase::decodeValue('2', 23));
        $this->assertSame(1, PostgreSQLDatabase::decodeValue('1', 21));
        $this->assertSame(true, PostgreSQLDatabase::decodeValue('t', 16));
        $this->assertSame(false, PostgreSQLDatabase::decodeValue('f', 16));
        $this->assertSame(1.5, PostgreSQLDatabase::decodeValue('1.5', 701));
        $this->assertSame('20.00', PostgreSQLDatabase::decodeValue('20.00', 1700));
        $this->assertSame('$20.00', PostgreSQLDatabase::decodeValue('$20.00', 790));
        $this->assertSame('00000000-0000-0000-0000-000000000000', PostgreSQLDatabase::decodeValue('00000000-0000-0000-0000-000000000000', 2950));
        $this->assertSame('infinity', PostgreSQLDatabase::decodeValue('infinity', 1114));
        $this->assertSame('{"a":1}', PostgreSQLDatabase::decodeValue('{"a":1}', 25));
        $this->assertSame(['a' => 1], PostgreSQLDatabase::decodeValue('{"a":1}', 114));
        $this->assertSame(['a' => 1], PostgreSQLDatabase::decodeValue('{"a":1}', 3802));
        $this->assertNull(PostgreSQLDatabase::decodeValue(null, 23));
    }

    public function testByteaUsesNodeBuffer(): void
    {
        $this->assertSame(
            ['type' => 'Buffer', 'data' => [0, 1]],
            PostgreSQLDatabase::decodeValue('\\x0001', 17),
        );
        $this->assertSame(
            ['type' => 'Buffer', 'data' => []],
            PostgreSQLDatabase::decodeValue('\\x', 17),
        );
        $this->assertSame(
            ['type' => 'Buffer', 'data' => [255]],
            PostgreSQLDatabase::decodeValue('\\377', 17),
        );
    }

    /** pdo_pgsql hands bytea over as a stream of already-unescaped bytes; a raw backslash is data, not an escape. */
    public function testByteaStreamIsNotUnescapedAgain(): void
    {
        $bytes = "\\x00\\377\x5c\x31\x32\x33\xff";
        $stream = fopen('php://memory', 'r+');
        fwrite($stream, $bytes);
        rewind($stream);

        $this->assertSame(
            ['type' => 'Buffer', 'data' => [92, 120, 48, 48, 92, 51, 55, 55, 92, 49, 50, 51, 255]],
            PostgreSQLDatabase::decodeValue($stream, 17, 'bytea'),
        );
    }

    public function testCatalogSqlAndTypeFallback(): void
    {
        $columns = PostgreSQLDatabase::columnsSql('public', 'orders');
        $this->assertStringContainsString('pg_attribute', $columns);
        $this->assertStringContainsString("n.nspname = 'public'", $columns);
        $this->assertStringContainsString("c.relname = 'orders'", $columns);
        $this->assertStringContainsString("c.relkind IN ('r', 'm')", $columns);
        $this->assertStringContainsString('NOT a.attisdropped', $columns);

        $sql = PostgreSQLDatabase::foreignKeysSql('public', 'orders', 'id');
        $this->assertStringContainsString('information_schema.columns', $sql);
        $this->assertStringContainsString("table_schema = 'public'", $sql);
        $this->assertStringContainsString("table_name != 'orders'", $sql);
        $this->assertStringContainsString("column_name = 'id'", $sql);
        $this->assertStringContainsString("column_name = 'order_id'", $sql);
        $this->assertStringContainsString("column_name = 'orderId'", $sql);

        $fallback = PostgreSQLDatabase::foreignKeysFallbackSql('public', 'orders', 'pk');
        $this->assertStringContainsString("column_name like 'orders%'", $fallback);
        $this->assertStringContainsString("column_name like '%\\_id'", $fallback);
        $this->assertStringContainsString("column_name like '%Id'", $fallback);
        $this->assertStringContainsString("column_name like '%\\_pk'", $fallback);
        $this->assertStringContainsString("column_name like '%Pk'", $fallback);
        $this->assertStringNotContainsString('\\\\', $fallback);

        $info = PostgreSQLDatabase::columnInfoSql('analytics', 'events');
        $this->assertStringContainsString('information_schema.columns', $info);
        $this->assertStringContainsString('UNION', $info);
        $this->assertStringContainsString("c.relkind = 'm'", $info);
        $this->assertStringContainsString('NOT a.attisdropped', $info);
        $this->assertStringContainsString("n.nspname = 'analytics'", $info);
        $this->assertStringContainsString("c.relname = 'events'", $info);
        $this->assertStringContainsString('ORDER BY "sortNumber"', $info);

        $this->assertSame(20, PostgreSQLDatabase::catalogTypeToOid('int8'));
        $this->assertSame(1043, PostgreSQLDatabase::catalogTypeToOid('varchar'));
        $this->assertSame(1043, PostgreSQLDatabase::catalogTypeToOid('not_a_real_type'));
        $this->assertSame(1043, PostgreSQLDatabase::catalogTypeToOid(''));
    }

}
