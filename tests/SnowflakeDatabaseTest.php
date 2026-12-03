<?php

declare(strict_types=1);

namespace Quill\Tests;

use InvalidArgumentException;
use PHPUnit\Framework\TestCase;
use Quill\Database\SnowflakeDatabase;
use ReflectionClassConstant;
use ReflectionMethod;

class SnowflakeDatabaseTest extends TestCase
{
    private const int FIXED = 0;
    private const int REAL = 1;
    private const int TEXT = 2;
    private const int DATE = 3;
    private const int TIMESTAMP_NTZ = 8;
    private const int ARRAY = 10;
    private const int BINARY = 11;
    private const int TIME = 12;
    private const int BOOLEAN = 13;
    private const int GEOGRAPHY = 14;

    public function testFormatConfigMatchesNode(): void
    {
        $got = SnowflakeDatabase::formatConfig('snowflake://analyst:p%40ss@xy12345.us-east-1/SPREE/COMPUTE_WH');
        $this->assertSame([
            'account' => 'xy12345.us-east-1',
            'username' => 'analyst',
            'password' => 'p@ss',
            'database' => 'SPREE',
            'warehouse' => 'COMPUTE_WH',
        ], $got);
    }

    public function testFormatConfigDefaults(): void
    {
        $got = SnowflakeDatabase::formatConfig('snowflake://xy12345');
        $this->assertSame('xy12345', $got['account']);
        $this->assertSame('', $got['username']);
        $this->assertSame('', $got['password']);
        $this->assertSame('', $got['database']);
        $this->assertSame('', $got['warehouse']);
    }

    public function testFormatConfigRejectsGarbage(): void
    {
        try {
            SnowflakeDatabase::formatConfig('not a url');
            $this->fail('expected Invalid URL');
        } catch (InvalidArgumentException $e) {
            $this->assertStringContainsString('Invalid URL', $e->getMessage());
        }
    }

    public function testLoginRequestUsesSessionRestAndKeepAlive(): void
    {
        $config = SnowflakeDatabase::formatConfig('snowflake://u:p@xy12345.us-east-1/SPREE/COMPUTE_WH');
        $request = SnowflakeDatabase::loginRequest($config);
        $this->assertStringStartsWith(
            'https://xy12345.us-east-1.snowflakecomputing.com/session/v1/login-request?',
            $request['url'],
        );
        $this->assertStringContainsString('warehouse=COMPUTE_WH', $request['url']);
        $this->assertStringContainsString('databaseName=SPREE', $request['url']);
        $this->assertMatchesRegularExpression('/requestId=[0-9a-f-]{36}/', $request['url']);
        $data = $request['body']['data'];
        $this->assertSame('JavaScript', $data['CLIENT_APP_ID']);
        $this->assertSame('1.6.0', $data['CLIENT_APP_VERSION']);
        $this->assertSame('xy12345', $data['ACCOUNT_NAME']);
        $this->assertSame('u', $data['LOGIN_NAME']);
        $this->assertSame('p', $data['PASSWORD']);
        $this->assertTrue($data['SESSION_PARAMETERS']['CLIENT_SESSION_KEEP_ALIVE']);

        $locator = SnowflakeDatabase::loginRequest(['account' => 'xy12345', 'username' => 'u', 'password' => 'p']);
        $this->assertStringStartsWith(
            'https://xy12345.snowflakecomputing.com/session/v1/login-request?',
            $locator['url'],
        );
        $this->assertSame('xy12345', $locator['body']['data']['ACCOUNT_NAME']);
    }

    public function testAccountEndpointMatchesSnowflakeSdkHost(): void
    {
        $this->assertSame(
            ['xy12345.us-east-1.aws.snowflakecomputing.com', 'xy12345'],
            SnowflakeDatabase::accountEndpoint('xy12345.us-east-1.aws'),
        );
        $this->assertSame(
            ['xy12345.snowflakecomputing.com', 'xy12345'],
            SnowflakeDatabase::accountEndpoint('xy12345'),
        );
        $this->assertSame(
            ['xy12345.snowflakecomputing.com', 'xy12345'],
            SnowflakeDatabase::accountEndpoint('xy12345.us-west-2'),
        );
        $this->assertSame(
            ['xy12345.snowflakecomputing.com', 'xy12345'],
            SnowflakeDatabase::accountEndpoint('xy12345.snowflakecomputing.com'),
        );
    }

    public function testQueryRequestSetsTokenAndAsyncFalse(): void
    {
        $request = SnowflakeDatabase::queryRequest('SELECT 1', 'tok');
        $this->assertStringStartsWith('/queries/v1/query-request?requestId=', $request['path']);
        $this->assertSame('SELECT 1', $request['body']['sqlText']);
        $this->assertFalse($request['body']['asyncExec']);
        $this->assertFalse($request['body']['disableOfflineChunks']);
        $this->assertIsInt($request['body']['querySubmissionTime']);
        $this->assertSame('Snowflake Token="tok"', $request['headers']['Authorization']);
    }

    public function testConnectIsLazy(): void
    {
        $config = SnowflakeDatabase::formatConfig('snowflake://u:p@xy12345.us-east-1/SPREE/COMPUTE_WH');
        $db = new SnowflakeDatabase();
        $db->connect($config);
        $db->disconnect();
        $db->disconnect();
        $this->expectNotToPerformAssertions();
    }

    public function testLogoutTimeoutIsShorterThanAQuery(): void
    {
        $logout = (new ReflectionClassConstant(SnowflakeDatabase::class, 'LOGOUT_TIMEOUT_SECONDS'))->getValue();
        $queryTimeout = (new ReflectionMethod(SnowflakeDatabase::class, 'http'))->getParameters()[4]->getDefaultValue();
        $this->assertSame(5, $logout);
        $this->assertSame(180, $queryTimeout);

        $disconnect = new ReflectionMethod(SnowflakeDatabase::class, 'disconnect');
        $source = file($disconnect->getFileName());
        $body = implode('', array_slice(
            $source,
            $disconnect->getStartLine() - 1,
            $disconnect->getEndLine() - $disconnect->getStartLine() + 1,
        ));
        $this->assertStringContainsString('LOGOUT_TIMEOUT_SECONDS', $body);
    }

    public function testSnowflakeDataTypeToPostgresOID(): void
    {
        $cases = [
            ['NUMBER', 'NUMBER', 1700],
            ['DECIMAL', 'DECIMAL', 1700],
            ['NUMERIC', 'NUMERIC', 1700],
            ['FIXED', 'FIXED', 1700],
            ['INT', 'INT', 23],
            ['INTEGER', 'INTEGER', 23],
            ['BIGINT', 'BIGINT', 20],
            ['SMALLINT', 'SMALLINT', 21],
            ['TINYINT', 'TINYINT', 21],
            ['BYTEINT', 'BYTEINT', 21],
            ['FLOAT', 'FLOAT', 701],
            ['FLOAT4', 'FLOAT4', 700],
            ['FLOAT8', 'FLOAT8', 701],
            ['DOUBLE', 'DOUBLE', 701],
            ['REAL', 'REAL', 700],
            ['BOOLEAN', 'BOOLEAN', 16],
            ['VARCHAR', 'VARCHAR', 1043],
            ['CHAR', 'CHAR', 1042],
            ['CHARACTER', 'CHARACTER', 1042],
            ['STRING', 'STRING', 25],
            ['TEXT', 'TEXT', 25],
            ['BINARY', 'BINARY', 17],
            ['VARBINARY', 'VARBINARY', 17],
            ['DATE', 'DATE', 1082],
            ['DATETIME', 'DATETIME', 1184],
            ['TIME', 'TIME', 1083],
            ['TIMESTAMP', 'TIMESTAMP', 1184],
            ['TIMESTAMP_LTZ', 'TIMESTAMP_LTZ', 1184],
            ['TIMESTAMP_NTZ', 'TIMESTAMP_NTZ', 1114],
            ['TIMESTAMP_TZ', 'TIMESTAMP_TZ', 1184],
            ['VARIANT', 'VARIANT', 3802],
            ['OBJECT', 'OBJECT', 3802],
            ['ARRAY', 'ARRAY', 2277],
            ['GEOGRAPHY', 'GEOGRAPHY', 25],
            ['GEOMETRY', 'GEOMETRY', 25],
            ['VECTOR', 'VECTOR', 3802],
            ['fixed lower', 'fixed', 1700],
            ['timestamp_ntz lower', 'timestamp_ntz', 1114],
            ['field FIXED', self::FIXED, 1700],
            ['field REAL', self::REAL, 700],
            ['field TEXT', self::TEXT, 25],
            ['field DATE', self::DATE, 1082],
            ['field TIMESTAMP_NTZ', self::TIMESTAMP_NTZ, 1114],
            ['field TIMESTAMP_LTZ', 6, 1184],
            ['field TIMESTAMP_TZ', 7, 1184],
            ['field BOOLEAN', self::BOOLEAN, 16],
            ['field BINARY', self::BINARY, 17],
            ['field VARIANT', 5, 3802],
            ['field ARRAY', self::ARRAY, 2277],
        ];
        foreach ($cases as [$name, $in, $oid]) {
            $this->assertSame($oid, SnowflakeDatabase::snowflakeDataTypeToPostgresOID($in), $name);
        }
        foreach (['empty' => '', 'nil' => null, 'unknown field' => 99] as $name => $in) {
            $this->assertNull(SnowflakeDatabase::snowflakeDataTypeToPostgresOID($in), $name);
        }
    }

    public function testQueryResultTypeToPostgresOID(): void
    {
        $cases = [
            ['GEOGRAPHY', 'GEOGRAPHY', 3802],
            ['GEOMETRY', 'GEOMETRY', 3802],
            ['field GEOGRAPHY', self::GEOGRAPHY, 3802],
            ['OBJECT', 'OBJECT', 3802],
            ['VARIANT', 'VARIANT', 3802],
            ['FIXED', 'FIXED', 1700],
            ['TIME', 'TIME', 1083],
        ];
        foreach ($cases as [$name, $in, $oid]) {
            $this->assertSame($oid, SnowflakeDatabase::queryResultTypeToPostgresOID($in), $name);
        }
        $this->assertNull(SnowflakeDatabase::queryResultTypeToPostgresOID('MAP'));
        $this->assertNull(SnowflakeDatabase::queryResultTypeToPostgresOID(99));
        $this->assertSame(0, SnowflakeDatabase::queryResultDataTypeId('MAP'));
        $this->assertSame(3802, SnowflakeDatabase::queryResultDataTypeId('GEOGRAPHY'));
        $this->assertSame(25, SnowflakeDatabase::snowflakeDataTypeToPostgresOID('GEOGRAPHY'));
    }

    public function testValueNumbers(): void
    {
        $this->assertSame(10.5, SnowflakeDatabase::normalizeValue('10.50', 'FIXED'));
        $twenty = SnowflakeDatabase::normalizeValue('20.00', 'FIXED');
        $this->assertSame(20, $twenty);
        $this->assertSame(0, SnowflakeDatabase::normalizeValue('0.00', 'NUMBER'));
        $this->assertSame(1, SnowflakeDatabase::normalizeValue(1, 'FIXED'));
        $this->assertSame(1.5, SnowflakeDatabase::normalizeValue(1.5, 'REAL'));
        $two = SnowflakeDatabase::normalizeValue(2.0, 'REAL');
        $this->assertSame(2, $two);
        $this->assertSame('20', json_encode(SnowflakeDatabase::normalizeValue('20.00', 'FIXED')));
    }

    public function testValueDates(): void
    {
        // rowset DATE cells are epoch days; timestamps are epoch seconds with a nanosecond fraction
        $this->assertSame('2024-01-01', SnowflakeDatabase::normalizeValue('19723', 'DATE'));
        $this->assertSame('2024-01-01', SnowflakeDatabase::normalizeValue('2024-01-01', 'DATE'));
        $this->assertSame('2024-01-01 00:00:00.000', SnowflakeDatabase::normalizeValue('1704067200', 'TIMESTAMP_NTZ'));
        $this->assertSame('2024-01-01 00:00:00.000', SnowflakeDatabase::normalizeValue('1704067200.000000000', 'TIMESTAMP_NTZ'));
        $this->assertSame('2024-06-15 12:30:00.000', SnowflakeDatabase::normalizeValue('1718454600', 'TIMESTAMP'));
        $this->assertSame('2024-01-01 00:00:00.123', SnowflakeDatabase::normalizeValue('1704067200.123999000', 'TIMESTAMP_NTZ'));
        $this->assertSame('2024-01-01 00:00:00.500', SnowflakeDatabase::normalizeValue('1704067200.5', 'TIMESTAMP_NTZ'));
        $this->assertSame('2024-01-01 00:00:00.000', SnowflakeDatabase::normalizeValue('2024-01-01 00:00:00.000', 'TIMESTAMP_NTZ'));
    }

    public function testValueTimestampTZ(): void
    {
        // TIMESTAMP_TZ carries the offset as minutes + 1440: -0800 is 960
        $this->assertSame('2024-01-01 00:00:00.000 -0800', SnowflakeDatabase::normalizeValue('1704096000.000000000 960', 'TIMESTAMP_TZ'));
        $this->assertSame('2024-01-01 08:00:00.000 +0000', SnowflakeDatabase::normalizeValue('1704096000.000000000 1440', 'TIMESTAMP_TZ'));
        $this->assertSame('2024-01-01 13:30:00.000 +0530', SnowflakeDatabase::normalizeValue('1704096000 1770', 'TIMESTAMP_TZ'));
        // TIMESTAMP_LTZ has no offset in the cell; without a session zone it renders in UTC
        $this->assertSame('2024-01-01 08:00:00.000 +0000', SnowflakeDatabase::normalizeValue('1704096000.000000000', 'TIMESTAMP_LTZ'));
    }

    public function testValueTime(): void
    {
        // rowset TIME cells are seconds since midnight
        $this->assertSame('00:00:00', SnowflakeDatabase::normalizeValue('0', 'TIME'));
        $this->assertSame('12:30:00', SnowflakeDatabase::normalizeValue('45000', 'TIME'));
        $this->assertSame('12:30:00', SnowflakeDatabase::normalizeValue('12:30:00.123', 'TIME'));
    }

    public function testValueNullTime(): void
    {
        $this->assertSame('NULL', SnowflakeDatabase::normalizeValue(null, 'TIME'));
        $this->assertSame('NULL', SnowflakeDatabase::normalizeValue(null, self::TIME));
        $this->assertNull(SnowflakeDatabase::normalizeValue(null, 'DATE'));
        $this->assertNull(SnowflakeDatabase::normalizeValue(null, 'TIMESTAMP_NTZ'));
    }

    public function testValueBooleanAndNull(): void
    {
        $this->assertSame(true, SnowflakeDatabase::normalizeValue(true, 'BOOLEAN'));
        $this->assertSame(false, SnowflakeDatabase::normalizeValue(false, 'BOOLEAN'));
        $this->assertNull(SnowflakeDatabase::normalizeValue(null, 'FIXED'));
        $this->assertNull(SnowflakeDatabase::normalizeValue(null));
    }

    public function testValueBinary(): void
    {
        $this->assertSame(
            '{"type":"Buffer","data":[97]}',
            json_encode(SnowflakeDatabase::normalizeValue('a', 'BINARY')),
        );
        $this->assertSame(
            '{"type":"Buffer","data":[98]}',
            json_encode(SnowflakeDatabase::normalizeValue('b', 'BINARY')),
        );
    }

    public function testValueVariant(): void
    {
        $this->assertSame('{"k":1}', json_encode(SnowflakeDatabase::normalizeValue('{"k": 1}', 'VARIANT')));
        $this->assertSame(
            ['label' => 'alpha', 'seq' => 1],
            SnowflakeDatabase::normalizeValue(['label' => 'alpha', 'seq' => 1], 'OBJECT'),
        );
        $this->assertSame([1, 2], SnowflakeDatabase::normalizeValue('[1, 2]', 'ARRAY'));
        $this->assertSame([1, 1], SnowflakeDatabase::normalizeValue([1, 1], 'ARRAY'));
        $place = SnowflakeDatabase::normalizeValue(
            '{"type": "Point", "coordinates": [-122.35, 37.55]}',
            'GEOGRAPHY',
        );
        ksort($place);
        $this->assertSame('{"coordinates":[-122.35,37.55],"type":"Point"}', json_encode($place));
        $this->assertSame(
            'POINT(-122.35 37.55)',
            SnowflakeDatabase::normalizeValue('POINT(-122.35 37.55)', 'GEOGRAPHY'),
        );
    }

    public function testValueTextIsNotJsonParsed(): void
    {
        $this->assertSame('{"k": 1}', SnowflakeDatabase::normalizeValue('{"k": 1}', 'TEXT'));
        $this->assertSame('alpha', SnowflakeDatabase::normalizeValue('alpha', 'TEXT'));
    }

    public function testValueRowJson(): void
    {
        $row = [
            'AMOUNT' => SnowflakeDatabase::normalizeValue('20.00', 'FIXED'),
            'BIN' => SnowflakeDatabase::normalizeValue('b', 'BINARY'),
            'DOC' => SnowflakeDatabase::normalizeValue('{"k": 2}', 'VARIANT'),
            'EVENT_DATE' => SnowflakeDatabase::normalizeValue('19730', 'DATE'),
            'FLAG' => SnowflakeDatabase::normalizeValue(false, 'BOOLEAN'),
            'NOTHING' => SnowflakeDatabase::normalizeValue(null, 'TEXT'),
            'T_TIME' => SnowflakeDatabase::normalizeValue(null, 'TIME'),
        ];
        $this->assertSame(
            '{"AMOUNT":20,"BIN":{"type":"Buffer","data":[98]},"DOC":{"k":2},"EVENT_DATE":"2024-01-08","FLAG":false,"NOTHING":null,"T_TIME":"NULL"}',
            json_encode($row),
        );
    }

    public function testShapeResultCoercesStringCells(): void
    {
        $result = SnowflakeDatabase::shapeResult(
            [
                ['name' => 'AMOUNT', 'type' => 'fixed'],
                ['name' => 'FLAG', 'type' => 'boolean'],
                ['name' => 'EVENT_DATE', 'type' => 'date'],
                ['name' => 'T_TIME', 'type' => 'time'],
                ['name' => 'PLACE', 'type' => 'geography'],
                ['name' => 'NOTE', 'type' => 'text'],
                ['name' => 'WEIRD', 'type' => 'map'],
            ],
            [[
                '20.00',
                '0',
                '19723',
                null,
                '{"type": "Point", "coordinates": [-122.35, 37.55]}',
                '{"k": 1}',
                'x',
            ]],
        );
        $this->assertSame(1700, $result['fields'][0]['dataTypeID']);
        $this->assertSame(16, $result['fields'][1]['dataTypeID']);
        $this->assertSame(1082, $result['fields'][2]['dataTypeID']);
        $this->assertSame(1083, $result['fields'][3]['dataTypeID']);
        $this->assertSame(3802, $result['fields'][4]['dataTypeID']);
        $this->assertSame(25, $result['fields'][5]['dataTypeID']);
        $this->assertSame(0, $result['fields'][6]['dataTypeID']);
        $this->assertSame(20, $result['rows'][0]['AMOUNT']);
        $this->assertSame(false, $result['rows'][0]['FLAG']);
        $this->assertSame('2024-01-01', $result['rows'][0]['EVENT_DATE']);
        $this->assertSame('NULL', $result['rows'][0]['T_TIME']);
        $this->assertSame('{"k": 1}', $result['rows'][0]['NOTE']);
        $this->assertSame('x', $result['rows'][0]['WEIRD']);
    }

    public function testParseChunkBodyAcceptsSnowflakeFragments(): void
    {
        // Chunk files are the rows without the enclosing brackets.
        $fragment = '["a1","Alpha","a1"],["b2","Beta","b2"]';
        $rows = [['a1', 'Alpha', 'a1'], ['b2', 'Beta', 'b2']];
        $this->assertSame($rows, SnowflakeDatabase::parseChunkBody($fragment));
        $this->assertSame($rows, SnowflakeDatabase::parseChunkBody("\n" . $fragment . "\n"));
        $this->assertSame($rows, SnowflakeDatabase::parseChunkBody(gzencode($fragment)));
        // Complete documents still work.
        $this->assertSame($rows, SnowflakeDatabase::parseChunkBody('[' . $fragment . ']'));
        $this->assertSame($rows, SnowflakeDatabase::parseChunkBody(json_encode(['rowset' => $rows])));
        $this->assertSame($rows, SnowflakeDatabase::parseChunkBody(json_encode(['data' => ['rowset' => $rows]])));
        $this->assertSame([], SnowflakeDatabase::parseChunkBody(''));
        $this->assertSame([], SnowflakeDatabase::parseChunkBody('{"other": 1}'));

        $this->expectException(\Quill\Exception\QueryException::class);
        SnowflakeDatabase::parseChunkBody('<html>denied</html>');
    }

    public function testCatalogSqlAndColumnInfo(): void
    {
        $schemas = SnowflakeDatabase::schemasSql();
        $this->assertStringContainsString('FROM INFORMATION_SCHEMA.SCHEMATA', $schemas);
        $this->assertStringContainsString("SCHEMA_NAME != 'INFORMATION_SCHEMA'", $schemas);

        $tables = SnowflakeDatabase::tablesSql('PUBLIC');
        $this->assertStringContainsString('TABLE_NAME as "tableName"', $tables);
        $this->assertStringContainsString('TABLE_SCHEMA as "schemaName"', $tables);
        $this->assertStringContainsString("WHERE  TABLE_SCHEMA = 'PUBLIC'", $tables);

        $columns = SnowflakeDatabase::columnsSql('PUBLIC', 'ORDERS');
        $this->assertStringContainsString("WHERE TABLE_SCHEMA = 'PUBLIC'", $columns);
        $this->assertStringContainsString("AND TABLE_NAME = 'ORDERS'", $columns);

        $infoSql = SnowflakeDatabase::columnInfoSql('PUBLIC', 'COVERAGE');
        $this->assertStringContainsString('COLUMN_NAME as "columnName"', $infoSql);
        $this->assertStringContainsString('DATA_TYPE as "dataType"', $infoSql);
        $this->assertStringContainsString("AND TABLE_NAME = 'COVERAGE'", $infoSql);

        $info = SnowflakeDatabase::tableColumnInfo('PUBLIC', 'COVERAGE', [
            ['columnName' => 'SEQ', 'dataType' => 'NUMBER'],
            ['columnName' => 'FLAG', 'dataType' => 'BOOLEAN'],
            ['columnName' => 'CREATED_NTZ', 'dataType' => 'TIMESTAMP_NTZ'],
            ['columnName' => 'DOC', 'dataType' => 'VARIANT'],
            ['columnName' => 'PLACE', 'dataType' => 'GEOGRAPHY'],
            ['columnName' => 'ODD', 'dataType' => 'fixed'],
        ]);
        $this->assertSame('PUBLIC.COVERAGE', $info['tableName']);
        $this->assertSame('PUBLIC.COVERAGE', $info['displayName']);
        $this->assertSame(1700, $info['columns'][0]['dataTypeID']);
        $this->assertSame('NUMBER', $info['columns'][0]['fieldType']);
        $this->assertSame(16, $info['columns'][1]['dataTypeID']);
        $this->assertSame(1114, $info['columns'][2]['dataTypeID']);
        $this->assertSame(3802, $info['columns'][3]['dataTypeID']);
        $this->assertSame(25, $info['columns'][4]['dataTypeID']);
        $this->assertSame('PLACE', $info['columns'][4]['columnName']);
        $this->assertSame('PLACE', $info['columns'][4]['displayName']);
        $this->assertSame(0, $info['columns'][5]['dataTypeID']);
    }

    public function testForeignKeySqlMatchesNodeHeuristic(): void
    {
        $sql = SnowflakeDatabase::foreignKeysSql('PUBLIC', 'orders', 'id');
        $this->assertStringContainsString("AND TABLE_NAME = 'PUBLIC'", $sql);
        $this->assertStringContainsString("and TABLE_NAME != 'orders'", $sql);
        $this->assertStringContainsString("or COLUMN_NAME = 'order_id'", $sql);
        $this->assertStringContainsString("or COLUMN_NAME = 'orderId'", $sql);

        $fallback = SnowflakeDatabase::foreignKeysFallbackSql('PUBLIC', 'orders', 'id');
        $this->assertStringContainsString("like 'order%'", $fallback);
        $this->assertStringContainsString("like '%\\_id'", $fallback);
        $this->assertStringContainsString("like '%Id'", $fallback);

        $this->assertSame(
            ['user_id'],
            SnowflakeDatabase::reduceForeignKeys(['id', '_id_', 'user_id'], true),
        );
        $this->assertSame(
            ['order_id'],
            SnowflakeDatabase::reduceForeignKeys(['order_id', 'order_id'], false),
        );
    }
}
