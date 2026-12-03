<?php

declare(strict_types=1);

namespace Quill\Tests;

use DateTimeImmutable;
use DateTimeZone;
use PHPUnit\Framework\TestCase;
use Quill\Database\MySQLDatabase;

class MySQLDatabaseTest extends TestCase
{
    /**
     * Naive local datetime rendered the way Date.toISOString() would.
     */
    private function jsISO(int $year, int $month, int $day, int $hour, int $minute, int $second, int $milli): string
    {
        $local = new DateTimeImmutable(
            sprintf('%04d-%02d-%02d %02d:%02d:%02d.%03d', $year, $month, $day, $hour, $minute, $second, $milli),
            new DateTimeZone(date_default_timezone_get()),
        );

        return $local->setTimezone(new DateTimeZone('UTC'))->format('Y-m-d\TH:i:s.v\Z');
    }

    private function withTimezone(string $timezone, callable $fn): void
    {
        $previous = date_default_timezone_get();
        $previousTz = getenv('TZ');
        date_default_timezone_set($timezone);
        putenv('TZ=' . $timezone);
        try {
            $fn();
        } finally {
            date_default_timezone_set($previous);
            if ($previousTz === false) {
                putenv('TZ');
            } else {
                putenv('TZ=' . $previousTz);
            }
        }
    }

    public function testFormatMysqlConfigMatchesNode(): void
    {
        $got = MySQLDatabase::formatConfig('mysql://u:p@db.example.com:3307/shop');
        $this->assertSame([
            'host' => 'db.example.com',
            'user' => 'u',
            'password' => 'p',
            'database' => 'shop',
            'port' => 3307,
            'ssl' => ['rejectUnauthorized' => false],
        ], $got);
    }

    public function testFormatMysqlConfigCanOptOutOfPersistent(): void
    {
        $config = MySQLDatabase::formatConfig('mysql://u:p@db.example.com/shop?persistent=false');
        $this->assertFalse($config['persistent']);
        $this->assertSame('db.example.com', MySQLDatabase::connectConfig($config)['host']);

        $persistent = MySQLDatabase::formatConfig('mysql://u:p@db.example.com/shop');
        $this->assertArrayNotHasKey('persistent', $persistent);
        $this->assertSame('p:db.example.com', MySQLDatabase::connectConfig($persistent)['host']);
    }

    public function testFormatMysqlConfigHonorsSslMode(): void
    {
        $base = 'mysql://u:p@db.example.com:3306/shop';
        $this->assertFalse(MySQLDatabase::formatConfig($base . '?sslmode=disable')['ssl']);
        $this->assertSame(
            ['rejectUnauthorized' => false],
            MySQLDatabase::formatConfig($base . '?sslmode=no-verify')['ssl'],
        );
        $this->assertSame([], MySQLDatabase::formatConfig($base . '?sslmode=require')['ssl']);
    }

    public function testFormatMysqlConfigDefaultsAndDecoding(): void
    {
        $got = MySQLDatabase::formatConfig('mysql://us%40er:p%40ss@localhost');
        $this->assertSame([
            'host' => 'localhost',
            'user' => 'us@er',
            'password' => 'p@ss',
            'database' => '',
            'port' => 3306,
            'ssl' => ['rejectUnauthorized' => false],
        ], $got);
    }

    public function testConnectConfigDoesNotOpenASocket(): void
    {
        // mysqli dials inside the constructor, so the live pool/ping checks in
        // Go's TestConnectToMysqlPoolIsLazy are skipped. connectConfig is the
        // pure helper that test wraps: limit 24, persistent host, no socket.
        $database = new MySQLDatabase();
        $database->disconnect();

        $config = MySQLDatabase::connectConfig([
            'host' => '127.0.0.1',
            'user' => 'u',
            'password' => 'p@ss',
            'database' => 'shop',
            'port' => 1,
        ]);
        $this->assertSame(MySQLDatabase::MYSQL_CONNECTION_LIMIT, $config['connectionLimit']);
        $this->assertSame(24, $config['connectionLimit']);
        $this->assertSame('p:127.0.0.1', $config['host']);
        $this->assertSame('u', $config['user']);
        $this->assertSame('p@ss', $config['password']);
        $this->assertSame('shop', $config['database']);
        $this->assertSame(1, $config['port']);
    }

    public function testMysqlDataTypeIDToPostgresTypeIsNodesTable(): void
    {
        $pairs = [
            [0, 23],
            [1, 23],
            [2, 23],
            [3, 23],
            [8, 23],
            [9, 23],
            [13, 23],
            [4, 701],
            [5, 701],
            [7, 1114],
            [12, 1114],
            [10, 1082],
            [242, 1082],
            [15, 1043],
            [25, 1043],
            [250, 1043],
            [254, 1043],
            [255, 1043],
            [16, 17],
            [245, 17],
            [246, 17],
            [247, 17],
            [248, 17],
            [251, 17],
            [253, 1043],
            [252, 1043],
            [9999, 1043],
        ];
        foreach ($pairs as [$typeCode, $oid]) {
            $this->assertSame($oid, MySQLDatabase::mysqlDataTypeIDToPostgresType($typeCode), "type $typeCode");
        }
    }

    public function testMysqlTextDataTypeToPostgresOIDIsNodesTable(): void
    {
        $pairs = [
            ['bigint', 20],
            ['tinyint', 21],
            ['smallint', 21],
            ['int', 23],
            ['float', 701],
            ['double', 701],
            ['varchar', 1043],
            ['char', 1042],
            ['timestamp', 1114],
            ['date', 1082],
            ['datetime', 1114],
            ['time', 1083],
            ['year', 23],
            ['binary', 17],
            ['blob', 17],
            ['text', 25],
            ['json', 114],
            ['decimal', 1043],
            ['enum', 1043],
        ];
        foreach ($pairs as [$dataType, $oid]) {
            $this->assertSame($oid, MySQLDatabase::catalogTypeToOid($dataType), $dataType);
        }
    }

    public function testMysqlFieldTypeCodeZeroFallsThroughLikeNode(): void
    {
        $this->assertSame(23, MySQLDatabase::mysqlDataTypeIDToPostgresType(0));
        $this->assertSame(1043, MySQLDatabase::mysqlFieldOIDFromTypeCode(0));
        $this->assertSame(17, MySQLDatabase::mysqlFieldOIDFromTypeCode(246));
        $this->assertSame(17, MySQLDatabase::mysqlFieldOIDFromTypeCode(245));
        $this->assertSame(1043, MySQLDatabase::mysqlFieldOIDFromTypeCode(253));
        $this->assertSame(1043, MySQLDatabase::mysqlFieldOIDFromTypeCode(252));
    }

    public function testMysqlIntegersAndFloatsAreNumbers(): void
    {
        $this->assertSame(42, MySQLDatabase::mysql2Value('42', MySQLDatabase::MYSQL_TYPE_LONG));
        $this->assertSame(-7, MySQLDatabase::mysql2Value('-7', MySQLDatabase::MYSQL_TYPE_TINY));
        $this->assertSame(2024, MySQLDatabase::mysql2Value('2024', MySQLDatabase::MYSQL_TYPE_YEAR));
        $this->assertSame(9007199254740993, MySQLDatabase::mysql2Value('9007199254740993', MySQLDatabase::MYSQL_TYPE_LONGLONG));
        $this->assertSame(1.5, MySQLDatabase::mysql2Value('1.5', MySQLDatabase::MYSQL_TYPE_DOUBLE));
        $this->assertSame(1.5, MySQLDatabase::mysql2Value('1.5', MySQLDatabase::MYSQL_TYPE_FLOAT));
    }

    public function testMysqlDecimalsAreStrings(): void
    {
        $this->assertSame('20.00', MySQLDatabase::mysql2Value('20.00', MySQLDatabase::MYSQL_TYPE_NEWDECIMAL));
        $this->assertSame('20.00', MySQLDatabase::mysql2Value('20.00', MySQLDatabase::MYSQL_TYPE_DECIMAL));
        $this->assertSame('20.00', MySQLDatabase::mysql2Value('20.00', MySQLDatabase::MYSQL_TYPE_NEWDECIMAL));
    }

    public function testMysqlDatesBecomeLocalJSDatesSerialisedAsUTCISO(): void
    {
        $this->withTimezone('America/New_York', function (): void {
            $this->assertSame(
                $this->jsISO(2024, 1, 2, 0, 0, 0, 0),
                MySQLDatabase::mysql2Value('2024-01-02', MySQLDatabase::MYSQL_TYPE_DATE),
            );
            $this->assertNull(MySQLDatabase::mysql2Value('2024-1-2', MySQLDatabase::MYSQL_TYPE_DATE), 'unpadded date should be null');
            $this->assertNull(MySQLDatabase::mysql2Value('0000-00-00', MySQLDatabase::MYSQL_TYPE_DATE), 'zero date should be null');
        });
    }

    public function testMysqlDatetimesBecomeLocalJSDatesSerialisedAsUTCISO(): void
    {
        $this->withTimezone('America/New_York', function (): void {
            $want = $this->jsISO(2024, 1, 2, 10, 11, 12, 0);
            $this->assertSame($want, MySQLDatabase::mysql2Value('2024-01-02 10:11:12', MySQLDatabase::MYSQL_TYPE_DATETIME));
            $this->assertSame($want, MySQLDatabase::mysql2Value('2024-01-02 10:11:12', MySQLDatabase::MYSQL_TYPE_TIMESTAMP));
            $this->assertSame(
                $this->jsISO(2024, 1, 2, 10, 11, 12, 123),
                MySQLDatabase::mysql2Value('2024-01-02 10:11:12.123456', MySQLDatabase::MYSQL_TYPE_DATETIME),
            );
            $this->assertSame(
                $this->jsISO(2024, 1, 2, 10, 11, 12, 500),
                MySQLDatabase::mysql2Value('2024-01-02 10:11:12.5', MySQLDatabase::MYSQL_TYPE_DATETIME),
            );
            $this->assertNull(
                MySQLDatabase::mysql2Value('0000-00-00 00:00:00', MySQLDatabase::MYSQL_TYPE_DATETIME),
                'zero datetime should be null',
            );
        });
    }

    public function testMysqlDatetimeISOFormatShape(): void
    {
        $this->withTimezone('America/New_York', function (): void {
            $value = MySQLDatabase::mysql2Value('2024-01-02 10:11:12', MySQLDatabase::MYSQL_TYPE_DATETIME);
            $this->assertIsString($value);
            $this->assertSame(strlen('2024-01-02T10:11:12.000Z'), strlen($value));
            $this->assertStringEndsWith('.000Z', $value);
            $this->assertSame('T', $value[10]);
        });
    }

    public function testMysqlDatetimeFollowsDstTransitions(): void
    {
        $this->withTimezone('America/New_York', function (): void {
            $this->assertSame(
                $this->jsISO(2024, 3, 10, 2, 30, 0, 0),
                MySQLDatabase::mysql2Value('2024-03-10 02:30:00', MySQLDatabase::MYSQL_TYPE_DATETIME),
                'spring-forward gap',
            );
            $this->assertSame(
                $this->jsISO(2024, 11, 3, 1, 30, 0, 0),
                MySQLDatabase::mysql2Value('2024-11-03 01:30:00', MySQLDatabase::MYSQL_TYPE_DATETIME),
                'fall-back overlap',
            );
            $this->assertSame(
                $this->jsISO(2038, 7, 1, 0, 30, 0, 0),
                MySQLDatabase::mysql2Value('2038-07-01 00:30:00', MySQLDatabase::MYSQL_TYPE_DATETIME),
                'dst rule past the default transition list',
            );
        });
    }

    public function testMysqlTimeIsRawText(): void
    {
        $this->assertSame('10:11:12', MySQLDatabase::mysql2Value('10:11:12', MySQLDatabase::MYSQL_TYPE_TIME));
        $this->assertSame('-838:59:59', MySQLDatabase::mysql2Value('-838:59:59', MySQLDatabase::MYSQL_TYPE_TIME));
        $this->assertSame('10:11:12.500000', MySQLDatabase::mysql2Value('10:11:12.500000', MySQLDatabase::MYSQL_TYPE_TIME));
    }

    public function testMysqlJSONIsParsed(): void
    {
        $this->assertSame(['a' => [1, 2]], MySQLDatabase::mysql2Value('{"a": [1, 2]}', MySQLDatabase::MYSQL_TYPE_JSON));
        $this->assertSame('x', MySQLDatabase::mysql2Value('"x"', MySQLDatabase::MYSQL_TYPE_JSON));
    }

    public function testMysqlBitAndBinaryColumnsSerialiseLikeNodeBuffers(): void
    {
        $this->assertSame(
            ['type' => 'Buffer', 'data' => [1]],
            MySQLDatabase::mysql2Value("\x01", MySQLDatabase::MYSQL_TYPE_BIT),
        );
        $this->assertSame(
            ['type' => 'Buffer', 'data' => [0, 1]],
            MySQLDatabase::mysql2Value("\x00\x01", MySQLDatabase::MYSQL_TYPE_VAR_STRING, MySQLDatabase::MYSQL_BINARY_CHARSET),
        );
        $this->assertSame(
            ['type' => 'Buffer', 'data' => [0, 1]],
            MySQLDatabase::mysql2Value("\x00\x01", MySQLDatabase::MYSQL_TYPE_BLOB, MySQLDatabase::MYSQL_BINARY_CHARSET),
        );
    }

    public function testMysqlTextColumnsDecodeUTF8(): void
    {
        $this->assertSame('héllo', MySQLDatabase::mysql2Value("h\xc3\xa9llo", MySQLDatabase::MYSQL_TYPE_VAR_STRING, 255));
        $this->assertSame('already', MySQLDatabase::mysql2Value('already', MySQLDatabase::MYSQL_TYPE_STRING));
        $this->assertNull(MySQLDatabase::mysql2Value(null, MySQLDatabase::MYSQL_TYPE_LONG), 'null integer should be nil');
        $this->assertNull(MySQLDatabase::mysql2Value('', MySQLDatabase::MYSQL_TYPE_NULL), 'NULL type should be nil');
        $this->assertSame(
            ['type' => 'Buffer', 'data' => [255]],
            MySQLDatabase::mysql2Value("\xff", MySQLDatabase::MYSQL_TYPE_VAR_STRING, 255),
        );
        $this->assertSame('{"a":1}', MySQLDatabase::mysql2Value('{"a":1}', MySQLDatabase::MYSQL_TYPE_VAR_STRING, 255));
    }

    public function testMysqlDecodedRowsAreJSONSerialisable(): void
    {
        $row = [
            'n' => MySQLDatabase::mysql2Value('1', MySQLDatabase::MYSQL_TYPE_LONG),
            'd' => MySQLDatabase::mysql2Value('20.00', MySQLDatabase::MYSQL_TYPE_NEWDECIMAL),
            't' => MySQLDatabase::mysql2Value('2024-01-02 10:11:12', MySQLDatabase::MYSQL_TYPE_DATETIME),
            'b' => MySQLDatabase::mysql2Value("\x01", MySQLDatabase::MYSQL_TYPE_BIT),
            'j' => MySQLDatabase::mysql2Value('[1]', MySQLDatabase::MYSQL_TYPE_JSON),
        ];
        $raw = json_encode($row);
        $this->assertNotFalse($raw);
        foreach (['"n":1', '"d":"20.00"', '"data":[1]', '"type":"Buffer"', '"j":[1]'] as $piece) {
            $this->assertStringContainsString($piece, $raw, $raw);
        }
    }

    public function testMysqlSchemasSQLExcludesSystemSchemas(): void
    {
        $sql = MySQLDatabase::schemasSql();
        foreach (['information_schema', 'performance_schema', 'sys'] as $excluded) {
            $this->assertStringContainsString("!= '" . $excluded . "'", $sql, $sql);
        }
    }

    public function testMysqlTablesBySchemaSQL(): void
    {
        $shop = MySQLDatabase::tablesSql('shop');
        $crm = MySQLDatabase::tablesSql('crm');
        $this->assertStringContainsString("WHERE TABLE_SCHEMA = 'shop'", $shop);
        $this->assertStringContainsString("WHERE TABLE_SCHEMA = 'crm'", $crm);
        $this->assertStringContainsString('SELECT TABLE_NAME, TABLE_SCHEMA FROM INFORMATION_SCHEMA.TABLES', $shop);
    }

    public function testMysqlColumnsByTableSQL(): void
    {
        $sql = MySQLDatabase::columnsSql('shop', 'orders');
        $this->assertStringContainsString("TABLE_SCHEMA = 'shop' AND TABLE_NAME = 'orders'", $sql);
    }

    public function testMysqlForeignKeysSQL(): void
    {
        $first = MySQLDatabase::foreignKeysSql('shop', 'orders', 'id');
        $this->assertStringContainsString("column_name = 'order\\_id'", $first, $first);
        $this->assertStringContainsString("column_name = 'orderId'", $first, $first);
        $this->assertStringContainsString("table_name != 'orders'", $first, $first);
        $this->assertStringNotContainsString(' like ', strtolower($first), $first);

        $fallback = MySQLDatabase::foreignKeysFallbackSql('shop', 'orders', 'id');
        $this->assertStringContainsString("column_name like 'order%'", $fallback, $fallback);
        $this->assertStringContainsString("column_name like '%\\_id'", $fallback, $fallback);
        $this->assertStringContainsString("column_name like '%Id'", $fallback, $fallback);
    }

    public function testMysqlForeignKeyFirstPassFiltersAndDedupes(): void
    {
        $this->assertSame(
            ['order_id', 'orderId'],
            MySQLDatabase::reduceForeignKeys(['id', 'order_id', 'order_id', 'orderId', '_id_'], true),
        );
        $this->assertSame(
            ['customer_id', 'x_id'],
            MySQLDatabase::reduceForeignKeys(['customer_id', 'x_id', 'customer_id'], false),
        );
        $this->assertSame([], MySQLDatabase::reduceForeignKeys(['id', '_id_'], true));
    }

    public function testMysqlTableLeavesCatalogEmpty(): void
    {
        $table = MySQLDatabase::tablesFromRows([['TABLE_NAME' => 'orders', 'TABLE_SCHEMA' => 'shop']])[0];
        $this->assertSame('orders', $table['tableName']);
        $this->assertSame('shop', $table['schemaName']);
        $this->assertSame('', $table['catalogName']);
    }

    public function testMysqlSchemaColumnInfoMapsTextTypes(): void
    {
        $info = MySQLDatabase::tableColumnInfo('shop', 'orders', [
            ['columnName' => 'id', 'dataType' => 'bigint'],
            ['columnName' => 'amount', 'dataType' => 'decimal'],
            ['columnName' => 'meta', 'dataType' => 'json'],
        ]);
        $this->assertSame([
            'tableName' => 'shop.orders',
            'displayName' => 'shop.orders',
            'columns' => [
                ['columnName' => 'id', 'displayName' => 'id', 'dataTypeID' => 20, 'fieldType' => 'bigint'],
                ['columnName' => 'amount', 'displayName' => 'amount', 'dataTypeID' => 1043, 'fieldType' => 'decimal'],
                ['columnName' => 'meta', 'displayName' => 'meta', 'dataTypeID' => 114, 'fieldType' => 'json'],
            ],
        ], $info);

        $raw = json_encode($info);
        $this->assertNotFalse($raw);
        foreach ([
            '"tableName":"shop.orders"',
            '"displayName":"shop.orders"',
            '"columnName":"id"',
            '"fieldType":"bigint"',
            '"dataTypeID":20',
        ] as $piece) {
            $this->assertStringContainsString($piece, $raw, $raw);
        }

        $empty = MySQLDatabase::tableColumnInfo('shop', 'orders', []);
        $this->assertSame('shop.orders', $empty['tableName']);
        $this->assertCount(0, $empty['columns']);

        $sql = MySQLDatabase::columnInfoSql('shop', 'orders');
        $this->assertStringContainsString('COLUMN_NAME as columnName', $sql, $sql);
        $this->assertStringContainsString('DATA_TYPE as dataType', $sql, $sql);
        $this->assertStringContainsString("TABLE_SCHEMA = 'shop'", $sql, $sql);
        $this->assertStringContainsString("TABLE_NAME = 'orders'", $sql, $sql);
    }
}
