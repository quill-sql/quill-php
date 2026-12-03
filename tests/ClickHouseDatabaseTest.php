<?php

declare(strict_types=1);

namespace Quill\Tests;

use InvalidArgumentException;
use PHPUnit\Framework\TestCase;
use Quill\Database\ClickHouseDatabase;
use Quill\Exception\ClickHouseException;
use Quill\Exception\ConfigurationException;
use RuntimeException;

class ClickHouseDatabaseTest extends TestCase
{
    public function testFormatConfigMatchesNode(): void
    {
        $got = ClickHouseDatabase::formatConfig('https://u:p@abc.clickhouse.cloud:8443/db');
        $this->assertSame([
            'url' => 'https://abc.clickhouse.cloud:8443',
            'username' => 'u',
            'password' => 'p',
        ], $got);
    }

    public function testFormatConfigDefaults(): void
    {
        $got = ClickHouseDatabase::formatConfig('http://localhost:8123');
        $this->assertSame([
            'url' => 'http://localhost:8123',
            'username' => 'default',
            'password' => '',
        ], $got);

        $got = ClickHouseDatabase::formatConfig('http://user@localhost');
        $this->assertSame('http://localhost', $got['url']);
        $this->assertSame('user', $got['username']);
        $this->assertSame('', $got['password']);
    }

    public function testFormatConfigKeepsCredentialsAsWritten(): void
    {
        $got = ClickHouseDatabase::formatConfig('http://us%40er:p%40ss@h:8123');
        $this->assertSame('us%40er', $got['username']);
        $this->assertSame('p%40ss', $got['password']);
        $this->assertSame('http://h:8123', $got['url']);
    }

    public function testFormatConfigRejectsGarbage(): void
    {
        try {
            ClickHouseDatabase::formatConfig('not a url');
            $this->fail('expected Invalid URL');
        } catch (InvalidArgumentException $e) {
            $this->assertStringContainsString('Invalid URL', $e->getMessage());
        }
    }

    public function testFormatConfigBracketsIpv6(): void
    {
        $got = ClickHouseDatabase::formatConfig('http://u:p@[2001:db8::1]:8123');
        $this->assertSame('http://[2001:db8::1]:8123', $got['url']);
        $this->assertSame('u', $got['username']);
        $this->assertSame('p', $got['password']);
    }

    public function testConnectRejectsNonHttpProtocol(): void
    {
        $db = new ClickHouseDatabase();
        try {
            $db->connect(['url' => 'clickhouse://h:9000']);
            $this->fail('expected protocol error');
        } catch (ConfigurationException $e) {
            $this->assertSame(
                'ClickHouse URL protocol must be either http or https. Got: clickhouse:',
                $e->getMessage(),
            );
        }
    }

    public function testDefaultPorts(): void
    {
        $http = new ClickHouseDatabase();
        $http->connect(['url' => 'http://h']);
        $https = new ClickHouseDatabase();
        $https->connect(['url' => 'https://h']);
        $explicit = new ClickHouseDatabase();
        $explicit->connect(['url' => 'http://h:9000']);

        $this->assertSame('http://h:8123', $http->clientConfig()['url']);
        $this->assertSame('https://h:8443', $https->clientConfig()['url']);
        $this->assertSame('http://h:9000', $explicit->clientConfig()['url']);
        $this->assertSame('default', $http->clientConfig()['username']);
        $this->assertSame('default', $http->clientConfig()['database']);

        $request = ClickHouseDatabase::buildRequest($http->clientConfig(), 'SELECT 1');
        $parts = parse_url($request['url']);
        $this->assertSame('h', $parts['host']);
        $this->assertSame(8123, $parts['port']);
        $this->assertStringNotContainsString('session_id', $request['url']);
        $this->assertSame('POST', $request['method']);
        $this->assertSame('SELECT 1 FORMAT JSON', $request['body']);
    }

    public function testParseTypeDirectLookup(): void
    {
        $this->assertNotEmpty(ClickHouseDatabase::CLICKHOUSE_PG_TYPE_MAP);
        foreach (ClickHouseDatabase::CLICKHOUSE_PG_TYPE_MAP as $name => $oid) {
            $this->assertSame($oid, ClickHouseDatabase::parseType($name), $name);
        }
    }

    public function testParseTypeWrapped(): void
    {
        $cases = [
            ['Nullable(String)', 25],
            ['Nullable(Int64)', 20],
            ['LowCardinality(String)', 25],
            ['LowCardinality(Nullable(String))', 25],
            ['Nullable(LowCardinality(UInt8))', 21],
            ['Array(String)', 2277],
            ['Array(Nullable(Int32))', 2277],
            ['Tuple(String, UInt8)', 2277],
            ['Map(String, UInt64)', 3802],
            ['AggregateFunction(uniq, UInt64)', 3802],
            ['SimpleAggregateFunction(sum, UInt64)', 3802],
            ["Enum8('a' = 1, 'b' = 2)", 10045],
            ["Enum16('a' = 1)", 10045],
            ['Decimal(10, 2)', 1700],
            ['Decimal32(4)', 1700],
            ['Decimal64(4)', 1700],
            ['Decimal128(4)', 1700],
            ['Decimal256(4)', 1700],
            ["DateTime('UTC')", 1184],
            ['DateTime64(3)', 1184],
            ["DateTime64(3, 'UTC')", 1184],
            ['FixedString(16)', 1042],
            ['string', 25],
            ['UINT64', 20],
            ['datetime', 1184],
            ['  Double   Precision ', 701],
            ['Nullable( Float64 )', 701],
        ];
        foreach ($cases as [$name, $oid]) {
            $this->assertSame($oid, ClickHouseDatabase::parseType($name), $name);
        }
    }

    public function testParseTypeUnknownDefaultsToVarchar(): void
    {
        $this->assertSame(1043, ClickHouseDatabase::parseType('Variant(String, UInt8)'));
    }

    public function testParseErrorExtractsDbException(): void
    {
        $text = 'Received ClickHouse exception, code: 62, server response: Code: 62. '
            . "DB::Exception: Syntax error: failed at position 8 ('FROM'): FROM. "
            . 'Expected one of: token, Comma. (SYNTAX_ERROR) (version 24.1.2.5 '
            . '(official build)) (for url http://h:8123)';
        $error = ClickHouseDatabase::parseError(new RuntimeException($text));
        $this->assertInstanceOf(ClickHouseException::class, $error);
        $this->assertSame('62', $error->clickHouseCode);
        $this->assertSame('SYNTAX_ERROR', $error->clickHouseType);
        $this->assertSame(
            "Syntax error: failed at position 8 ('FROM'): FROM. Expected one of: token, Comma. ",
            $error->getMessage(),
        );
    }

    public function testParseErrorLeavesUnrelatedErrorsAlone(): void
    {
        $original = new RuntimeException('refused');
        $this->assertSame($original, ClickHouseDatabase::parseError($original));
    }

    public function testShapeResponseFieldsAndRows(): void
    {
        $body = <<<'JSON'
{
		"meta": [
			{"name": "id", "type": "UInt64"},
			{"name": "amount", "type": "Decimal(18, 2)"},
			{"name": "name", "type": "Nullable(String)"},
			{"name": "created", "type": "DateTime"},
			{"name": "tags", "type": "Array(String)"},
			{"name": "ratio", "type": "Float64"}
		],
		"data": [
			{"id": "1", "amount": 20, "name": "alice", "created": "2024-01-02 10:11:12", "tags": ["a", "b"], "ratio": 0.5},
			{"id": "9007199254740993", "amount": 1.5, "name": null, "created": "2024-01-03 00:00:00", "tags": [], "ratio": 2}
		],
		"rows": 2,
		"statistics": {"elapsed": 0.001, "rows_read": 2, "bytes_read": 1}
	}
JSON;
        $result = ClickHouseDatabase::shapeResponse($body);
        $this->assertSame([
            ['name' => 'id', 'dataTypeID' => 20],
            ['name' => 'amount', 'dataTypeID' => 1700],
            ['name' => 'name', 'dataTypeID' => 25],
            ['name' => 'created', 'dataTypeID' => 1184],
            ['name' => 'tags', 'dataTypeID' => 2277],
            ['name' => 'ratio', 'dataTypeID' => 701],
        ], $result['fields']);

        $this->assertSame('1', $result['rows'][0]['id']);
        $this->assertSame(20, $result['rows'][0]['amount']);
        $this->assertIsInt($result['rows'][0]['amount']);
        $this->assertSame('alice', $result['rows'][0]['name']);
        $this->assertSame('2024-01-02 10:11:12', $result['rows'][0]['created']);
        $this->assertSame(['a', 'b'], $result['rows'][0]['tags']);
        $this->assertSame(0.5, $result['rows'][0]['ratio']);
        $this->assertIsFloat($result['rows'][0]['ratio']);

        $this->assertSame('9007199254740993', $result['rows'][1]['id']);
        $this->assertSame(1.5, $result['rows'][1]['amount']);
        $this->assertIsFloat($result['rows'][1]['amount']);
        $this->assertNull($result['rows'][1]['name']);
        $this->assertSame('2024-01-03 00:00:00', $result['rows'][1]['created']);
        $this->assertSame([], $result['rows'][1]['tags']);
        $this->assertSame(2, $result['rows'][1]['ratio']);
        $this->assertIsInt($result['rows'][1]['ratio']);

        $request = ClickHouseDatabase::buildRequest(
            ['url' => 'http://h:8123', 'username' => 'u', 'password' => 'p'],
            'SELECT * FROM t;',
        );
        $this->assertSame('SELECT * FROM t FORMAT JSON', $request['body']);
    }

    public function testShapeResponseEmptyMeta(): void
    {
        $result = ClickHouseDatabase::shapeResponse('{"data":[]}');
        $this->assertSame([], $result['fields']);
        $this->assertSame([], $result['rows']);
    }

    public function testServerErrorUsesDbExceptionMessage(): void
    {
        $text = 'Received ClickHouse exception, code: 60, server response: Code: 60. '
            . "DB::Exception: Unknown table expression identifier 'nope' in scope "
            . 'SELECT * FROM nope. (UNKNOWN_TABLE) (version 24.1.2.5 (official build))';
        $error = ClickHouseDatabase::exceptionForStatus(500, $text);
        $this->assertInstanceOf(ClickHouseException::class, $error);
        $this->assertSame('60', $error->clickHouseCode);
        $this->assertSame('UNKNOWN_TABLE', $error->clickHouseType);
        $this->assertSame(
            "Unknown table expression identifier 'nope' in scope SELECT * FROM nope. ",
            $error->getMessage(),
        );
    }

    public function testParseErrorPropagatesNonServerErrors(): void
    {
        $original = new RuntimeException('read timed out');
        $error = ClickHouseDatabase::parseError($original);
        $this->assertSame($original, $error);
        $this->assertStringContainsString('read timed out', $error->getMessage());
    }

    public function testSchemasSql(): void
    {
        $request = ClickHouseDatabase::buildRequest(
            ['url' => 'http://h:8123', 'username' => 'u', 'password' => 'p'],
            ClickHouseDatabase::schemasSql(),
        );
        $sql = $request['body'];
        $this->assertStringContainsString('FROM system.tables', $sql);
        $this->assertStringContainsString("LOWER(database) NOT IN ('system', 'information_schema')", $sql);
        $this->assertStringEndsWith('FORMAT JSON', $sql);
    }

    public function testTablesBySchemaSql(): void
    {
        $rows = [
            ['table_name' => 'orders', 'table_schema' => 'shop'],
        ];
        $mapped = array_merge(
            ClickHouseDatabase::tablesFromRows($rows),
            ClickHouseDatabase::tablesFromRows($rows),
        );
        $this->assertSame([
            ['tableName' => 'orders', 'schemaName' => 'shop'],
            ['tableName' => 'orders', 'schemaName' => 'shop'],
        ], $mapped);

        $sql0 = ClickHouseDatabase::buildRequest(
            ['url' => 'http://h:8123'],
            ClickHouseDatabase::tablesSql('shop'),
        )['body'];
        $sql1 = ClickHouseDatabase::buildRequest(
            ['url' => 'http://h:8123'],
            ClickHouseDatabase::tablesSql('crm'),
        )['body'];
        $this->assertStringContainsString("WHERE database = 'shop'", $sql0);
        $this->assertStringContainsString('FROM system.tables', $sql0);
        $this->assertStringContainsString("WHERE database = 'crm'", $sql1);
        $this->assertStringContainsString('FROM system.tables', $sql1);
    }

    public function testColumnsByTableSql(): void
    {
        $sql = ClickHouseDatabase::buildRequest(
            ['url' => 'http://h:8123'],
            ClickHouseDatabase::columnsSql('shop', 'orders'),
        )['body'];
        $this->assertStringContainsString('FROM system.columns', $sql);
        $this->assertStringContainsString("WHERE database = 'shop' AND table = 'orders'", $sql);
    }

    public function testColumnInfoMapsTypes(): void
    {
        $rows = [
            ['columnName' => 'id', 'fieldType' => 'UInt64'],
            ['columnName' => 'amount', 'fieldType' => 'Decimal(18, 2)'],
            ['columnName' => 'meta', 'fieldType' => 'Map(String, String)'],
            ['columnName' => 'name', 'fieldType' => 'LowCardinality(Nullable(String))'],
        ];
        $got = [ClickHouseDatabase::tableColumnInfo('shop', 'orders', $rows)];
        $this->assertSame([[
            'tableName' => 'shop.orders',
            'displayName' => 'shop.orders',
            'columns' => [
                ['columnName' => 'id', 'displayName' => 'id', 'dataTypeID' => 20, 'fieldType' => 'UInt64'],
                ['columnName' => 'amount', 'displayName' => 'amount', 'dataTypeID' => 1700, 'fieldType' => 'Decimal(18, 2)'],
                ['columnName' => 'meta', 'displayName' => 'meta', 'dataTypeID' => 3802, 'fieldType' => 'Map(String, String)'],
                ['columnName' => 'name', 'displayName' => 'name', 'dataTypeID' => 25, 'fieldType' => 'LowCardinality(Nullable(String))'],
            ],
        ]], $got);

        $sql = ClickHouseDatabase::columnInfoSql('shop', 'orders');
        $this->assertStringContainsString('name as "columnName"', $sql);
        $this->assertStringContainsString('type as "fieldType"', $sql);
        $this->assertStringContainsString("WHERE database = 'shop'", $sql);
        $this->assertStringContainsString("AND table = 'orders'", $sql);
    }

    public function testForeignKeysFirstPass(): void
    {
        $names = ['id', 'order_id', 'order_id', 'orderId', '_id_'];
        $this->assertSame(['order_id', 'orderId'], ClickHouseDatabase::reduceForeignKeys($names, true));

        $sql = ClickHouseDatabase::foreignKeysSql('shop', 'orders', 'id');
        $this->assertStringContainsString('FROM information_schema.columns', $sql);
        $this->assertStringContainsString("column_name = 'order_id'", $sql);
        $this->assertStringContainsString("column_name = 'orderId'", $sql);

        $request = ClickHouseDatabase::buildRequest(['url' => 'http://h:8123'], $sql);
        $this->assertStringContainsString("column_name = 'order_id'", $request['body']);
        $this->assertStringEndsWith('FORMAT JSON', $request['body']);
    }

    public function testForeignKeysFallback(): void
    {
        $this->assertSame([], ClickHouseDatabase::reduceForeignKeys(['id'], true));
        $this->assertSame(
            ['customer_id', 'x_id'],
            ClickHouseDatabase::reduceForeignKeys(['customer_id', 'x_id', 'x_id'], false),
        );

        $sql = ClickHouseDatabase::foreignKeysFallbackSql('shop', 'orders', 'id');
        $this->assertStringContainsString("column_name like 'orders%'", $sql);
        $this->assertStringContainsString("column_name like '%\\_id'", $sql);
        $this->assertStringContainsString("column_name like '%Id'", $sql);
    }

    public function testDisconnectWithoutConnectIsNoop(): void
    {
        $db = new ClickHouseDatabase();
        $db->disconnect();
        $this->assertTrue($db->isClosed());
    }

    public function testDisconnectTwiceIsSafe(): void
    {
        $db = new ClickHouseDatabase();
        $db->connect(['url' => 'http://h:8123']);
        $db->disconnect();
        $db->disconnect();
        $this->assertTrue($db->isClosed());
    }

    public function testAuthHeadersMatchNode(): void
    {
        $http = ClickHouseDatabase::buildRequest(
            ['url' => 'http://h:8123', 'username' => 'u', 'password' => 'p'],
            'SELECT 1',
        );
        $this->assertSame('Basic ' . base64_encode('u:p'), $http['headers']['Authorization']);
        $this->assertSame('text/plain; charset=utf-8', $http['headers']['Content-Type']);
        $this->assertArrayNotHasKey('X-ClickHouse-User', $http['headers']);
        $this->assertArrayNotHasKey('X-ClickHouse-Key', $http['headers']);

        $https = ClickHouseDatabase::buildRequest(
            ['url' => 'https://h:8443', 'username' => 'u', 'password' => 'p'],
            'SELECT 1',
        );
        $this->assertArrayNotHasKey('Authorization', $https['headers']);
        $this->assertSame('text/plain; charset=utf-8', $https['headers']['Content-Type']);
        $this->assertSame('u', $https['headers']['X-ClickHouse-User']);
        $this->assertSame('p', $https['headers']['X-ClickHouse-Key']);
        $this->assertStringNotContainsString('session_id', $https['url']);
        $this->assertStringContainsString('database=default', $https['url']);
    }

    public function testConnectDoesNotDial(): void
    {
        $db = new ClickHouseDatabase();
        $db->connect(['url' => 'http://h:8123', 'username' => 'default']);
        $this->assertFalse($db->isClosed());
        $this->assertSame('http://h:8123', $db->clientConfig()['url']);
        $this->assertSame('default', $db->clientConfig()['database']);
    }
}
