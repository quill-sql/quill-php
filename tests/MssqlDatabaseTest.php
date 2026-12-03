<?php

declare(strict_types=1);

namespace Quill\Tests;

use PDO;
use PDOException;
use PDOStatement;
use PHPUnit\Framework\TestCase;
use Quill\Database\MssqlDatabase;
use ReflectionProperty;
use RuntimeException;
use Throwable;

class MssqlDatabaseTest extends TestCase
{
    public function testFormatMssqlConfigMatchesNode(): void
    {
        $got = MssqlDatabase::formatConfig('mssql://sa:p%40ss@sql.example.com:1434/shop');
        $this->assertSame('sql.example.com', $got['server']);
        $this->assertSame('sa', $got['user']);
        $this->assertSame('p@ss', $got['password']);
        $this->assertSame('shop', $got['database']);
        $this->assertSame(1434, $got['port']);
        $this->assertTrue($got['encrypt']);
        $this->assertTrue($got['trustServerCertificate']);
        $this->assertTrue($got['options']['encrypt']);
        $this->assertTrue($got['options']['trustServerCertificate']);
    }

    public function testFormatMssqlConfigDefaults(): void
    {
        $got = MssqlDatabase::formatConfig('mssql://localhost');
        $this->assertSame('localhost', $got['server']);
        $this->assertSame('', $got['user']);
        $this->assertSame('', $got['password']);
        $this->assertSame('', $got['database']);
        $this->assertSame(1433, $got['port']);
        $this->assertTrue($got['encrypt']);
        $this->assertTrue($got['trustServerCertificate']);
    }

    public function testFormatMssqlConfigUserIsNotPercentDecoded(): void
    {
        $got = MssqlDatabase::formatConfig('mssql://a%40b:c%2F+d@HOST/db');
        $this->assertSame('a%40b', $got['user']);
        $this->assertSame('c/+d', $got['password']);
        $this->assertSame('host', $got['server']);
        $this->assertSame('db', $got['database']);
        $this->assertSame(1433, $got['port']);
    }

    public function testFormatMssqlConfigRejectsBadPasswordEncoding(): void
    {
        try {
            MssqlDatabase::formatConfig('mssql://u:p%@h/db');
            $this->fail('expected error');
        } catch (Throwable $e) {
            $this->assertNotSame('', $e->getMessage());
        }
        try {
            MssqlDatabase::formatConfig('postgres://localhost');
            $this->fail('expected error');
        } catch (Throwable $e) {
            $this->assertNotSame('', $e->getMessage());
        }
    }

    public function testMssqlDSNAppliesTimeoutsAndEncryption(): void
    {
        $cfg = MssqlDatabase::formatConfig('mssql://u:p%40ss@h:1434/db');
        $this->assertSame('h', $cfg['server']);
        $this->assertSame(1434, $cfg['port']);
        $this->assertSame('u', $cfg['user']);
        $this->assertSame('p@ss', $cfg['password']);
        $this->assertSame('db', $cfg['database']);
        $this->assertSame(
            'sqlsrv:Server=h,1434;Database=db;LoginTimeout=15;Encrypt=true;TrustServerCertificate=true',
            MssqlDatabase::dsn($cfg),
        );
        $this->assertStringNotContainsString('CharacterSet', MssqlDatabase::dsn($cfg));
        $this->assertSame(15, MssqlDatabase::LOGIN_TIMEOUT_SECONDS);
        $this->assertSame(15, MssqlDatabase::QUERY_TIMEOUT_SECONDS);

        $off = MssqlDatabase::dsn([
            'server' => 'h',
            'port' => 1434,
            'database' => 'db',
            'encrypt' => false,
            'trustServerCertificate' => false,
        ]);
        $this->assertStringContainsString('Encrypt=false', $off);
        $this->assertStringContainsString('TrustServerCertificate=false', $off);
        $this->assertStringContainsString('LoginTimeout=15', $off);
    }

    public function testMssqlDriverNameIsSqlsrv(): void
    {
        $dsn = MssqlDatabase::dsn([
            'server' => 'localhost',
            'port' => 1433,
            'encrypt' => true,
            'trustServerCertificate' => true,
        ]);
        $this->assertStringStartsWith('sqlsrv:', $dsn);
        $db = new MssqlDatabase();
        $db->disconnect();
        if (!extension_loaded('pdo_sqlsrv') && !function_exists('odbc_connect')) {
            try {
                $db->connect([
                    'server' => 'localhost',
                    'port' => 1433,
                    'encrypt' => true,
                    'trustServerCertificate' => true,
                ]);
                $this->fail('expected error');
            } catch (RuntimeException $e) {
                $this->assertStringContainsString('pdo_sqlsrv', $e->getMessage());
            }
        }
    }

    public function testMssqlOdbcDsnUsesMicrosoftDriver(): void
    {
        $dsn = MssqlDatabase::odbcDsn([
            'server' => 'h',
            'port' => 1434,
            'database' => 'db',
            'user' => 'u',
            'password' => 'p@ss',
            'encrypt' => true,
            'trustServerCertificate' => true,
        ], 'ODBC Driver 18 for SQL Server');
        $this->assertSame(
            'odbc:Driver={ODBC Driver 18 for SQL Server};Server=h,1434;Database=db;UID=u;PWD=p@ss;LoginTimeout=15;Encrypt=yes;TrustServerCertificate=yes',
            $dsn,
        );
        $braced = MssqlDatabase::odbcDsn([
            'server' => 'h',
            'user' => 'u',
            'password' => 'a;b}c',
        ], 'ODBC Driver 18 for SQL Server');
        $this->assertStringContainsString('PWD={a;b}}c}', $braced);
        $this->assertSame(
            'ODBC Driver 18 for SQL Server',
            MssqlDatabase::preferredOdbcDriver([
                'ODBC Driver 13 for SQL Server' => 'ODBC Driver 13 for SQL Server',
                'ODBC Driver 18 for SQL Server' => 'ODBC Driver 18 for SQL Server',
            ]),
        );
    }

    public function testMssqlOdbcFieldTypesMatchCoverageOids(): void
    {
        $cases = [
            ['int', 0, 0, 23],
            ['nvarchar', 100, 0, 1043],
            ['decimal', 18, 2, 1700],
            ['bit', 0, 0, 16],
            ['date', 0, 0, 1082],
            ['datetime2', 7, 0, 1114],
            ['tinyint', 0, 0, 21],
            ['smallint', 0, 0, 21],
            ['bigint', 0, 0, 20],
            ['real', 0, 0, 700],
            ['float', 0, 0, 701],
            ['datetime', 0, 0, 1114],
            ['smalldatetime', 0, 0, 1114],
            ['datetimeoffset', 7, 0, 1184],
            ['time', 7, 0, 1083],
            ['money', 19, 4, 790],
            ['smallmoney', 10, 4, 790],
            ['numeric', 18, 4, 1700],
            ['char', 1, 0, 1042],
            ['nchar', 1, 0, 1042],
            ['text', 0, 0, 25],
            ['ntext', 0, 0, 25],
            ['binary', 8, 0, 17],
            ['varbinary', 0, 0, 17],
            ['image', 0, 0, 17],
            ['xml', 0, 0, 142],
            ['geography', 0, 0, 17],
            ['sql_variant', 0, 0, 1043],
            ['uniqueidentifier', 0, 0, 2950],
            ['decimal', 19, 4, 790],
            ['SQL_VARCHAR', 50, 0, 1043],
        ];
        foreach ($cases as [$typeName, $precision, $scale, $oid]) {
            $col = MssqlDatabase::columnFromOdbcField('c', $typeName, $precision, $scale);
            $mapped = MssqlDatabase::fieldTypeName(
                $col['driverType'],
                $col['precision'],
                $col['scale'],
                $col['hasPrec'],
            );
            $this->assertSame($oid, MssqlDatabase::catalogTypeToOid($mapped), $typeName . "($precision,$scale)");
        }
    }

    public function testMssqlOdbcRewriteCastsXmlUdtAndVariant(): void
    {
        $columns = [
            ['name' => 'seq', 'driverType' => 'int'],
            ['name' => 'doc_xml', 'driverType' => 'xml'],
            ['name' => 'variant', 'driverType' => 'sql_variant'],
            ['name' => 'shape', 'driverType' => 'udt'],
            ['name' => 'place', 'driverType' => 'geography'],
            ['name' => 'node', 'driverType' => 'hierarchyid'],
        ];
        $plan = MssqlDatabase::odbcFetchPlan($columns);
        $this->assertNotNull($plan);
        $sql = MssqlDatabase::odbcWrappedSql('SELECT * FROM [dbo].[coverage_native]', $plan['parts'], false);
        $this->assertStringContainsString('CAST([doc_xml] AS nvarchar(max)) AS [doc_xml]', $sql);
        $this->assertStringContainsString("CAST(SQL_VARIANT_PROPERTY([variant], 'BaseType') AS nvarchar(128)) AS [__quill_base_2]", $sql);
        $this->assertStringContainsString('CAST([shape] AS varbinary(max)) AS [shape]', $sql);
        $this->assertStringContainsString('CAST([place] AS varbinary(max)) AS [place]', $sql);
        $this->assertStringContainsString('CAST([node] AS varbinary(max)) AS [node]', $sql);
        $this->assertStringContainsString('FROM (SELECT * FROM [dbo].[coverage_native]) AS __quill_src', $sql);
        $this->assertSame(2, $plan['slots'][1]['src']);
        $this->assertNull($plan['slots'][1]['base']);
        $this->assertSame(3, $plan['slots'][2]['base']);
        $this->assertSame(4, $plan['slots'][2]['src']);
        $this->assertNull(MssqlDatabase::odbcFetchPlan([
            ['name' => 'a', 'driverType' => 'int'],
            ['name' => 'a', 'driverType' => 'xml'],
        ]));
    }

    public function testMssqlVariantBaseTypeMatchesTedious(): void
    {
        $this->assertSame(1, MssqlDatabase::variantValue('1', 'int'));
        $this->assertSame('two', MssqlDatabase::variantValue('two', 'varchar'));
        $this->assertSame('2024-02-01T00:00:00.000Z', MssqlDatabase::variantValue('2024-02-01', 'date'));
        $this->assertSame(4.5, MssqlDatabase::variantValue('4.50', 'decimal'));
        $this->assertTrue(MssqlDatabase::variantValue('1', 'bit'));
        $this->assertNull(MssqlDatabase::variantValue(null, 'int'));
    }

    public function testMssqlDataTypeToPostgresOIDIsNodesSwitch(): void
    {
        $cases = [
            ['bigint', 20],
            ['int', 23],
            ['smallint', 21],
            ['tinyint', 21],
            ['decimal', 1700],
            ['numeric', 1700],
            ['money', 790],
            ['smallmoney', 790],
            ['float', 701],
            ['real', 700],
            ['bit', 16],
            ['char', 1042],
            ['varchar', 1043],
            ['text', 25],
            ['nchar', 1042],
            ['nvarchar', 1043],
            ['ntext', 25],
            ['binary', 17],
            ['varbinary', 17],
            ['image', 17],
            ['date', 1082],
            ['datetime', 1114],
            ['datetime2', 1114],
            ['smalldatetime', 1114],
            ['time', 1083],
            ['datetimeoffset', 1184],
            ['uniqueidentifier', 2950],
            ['xml', 142],
            ['json', 114],
            ['sql_variant', 1043],
            ['geometry', 17],
            ['geography', 17],
            ['BigInt', 20],
            ['NVarChar', 1043],
            ['UniqueIdentifier', 2950],
            ['Variant', 1043],
            ['UDT', 1043],
            ['hierarchyid', 1043],
            ['', 1043],
        ];
        foreach ($cases as [$name, $oid]) {
            $this->assertSame($oid, MssqlDatabase::catalogTypeToOid($name), $name);
        }
    }

    public function testOdbcTypeNameReconstructsMssqlTypesNames(): void
    {
        $cases = [
            [MssqlDatabase::SQL_BIGINT, 19, 0, 'BigInt'],
            [MssqlDatabase::SQL_INTEGER, 10, 0, 'Int'],
            [MssqlDatabase::SQL_SMALLINT, 5, 0, 'SmallInt'],
            [MssqlDatabase::SQL_TINYINT, 3, 0, 'TinyInt'],
            [MssqlDatabase::SQL_BIT, 1, 0, 'Bit'],
            [MssqlDatabase::SQL_DECIMAL, 18, 2, 'Decimal'],
            [MssqlDatabase::SQL_DECIMAL, 19, 4, 'Money'],
            [MssqlDatabase::SQL_DECIMAL, 10, 4, 'SmallMoney'],
            [MssqlDatabase::SQL_NUMERIC, 19, 4, 'Numeric'],
            [MssqlDatabase::SQL_FLOAT, 53, null, 'Float'],
            [MssqlDatabase::SQL_DOUBLE, 53, null, 'Float'],
            [MssqlDatabase::SQL_REAL, 24, null, 'Real'],
            [MssqlDatabase::SQL_CHAR, 10, null, 'Char'],
            [MssqlDatabase::SQL_VARCHAR, 50, null, 'VarChar'],
            [MssqlDatabase::SQL_LONGVARCHAR, (1 << 31) - 1, null, 'Text'],
            [MssqlDatabase::SQL_WCHAR, 10, null, 'NChar'],
            [MssqlDatabase::SQL_WVARCHAR, 50, null, 'NVarChar'],
            [MssqlDatabase::SQL_WLONGVARCHAR, (1 << 30) - 1, null, 'NText'],
            [MssqlDatabase::SQL_BINARY, 16, null, 'Binary'],
            [MssqlDatabase::SQL_VARBINARY, 16, null, 'VarBinary'],
            [MssqlDatabase::SQL_LONGVARBINARY, (1 << 31) - 1, null, 'Image'],
            [MssqlDatabase::SQL_TYPE_DATE, 10, null, 'Date'],
            [MssqlDatabase::SQL_SS_TIME2, 16, 7, 'Time'],
            [MssqlDatabase::SQL_TYPE_TIME, 8, 0, 'Time'],
            [MssqlDatabase::SQL_TYPE_TIMESTAMP, 23, 3, 'DateTime'],
            [MssqlDatabase::SQL_SS_TIMESTAMP_OFFSET, 34, 7, 'DateTimeOffset'],
            [MssqlDatabase::SQL_GUID, 36, null, 'UniqueIdentifier'],
            [MssqlDatabase::SQL_SS_XML, 0, null, 'Xml'],
            [MssqlDatabase::SQL_SS_UDT, 0, null, 'Geography'],
            [MssqlDatabase::SQL_SS_VARIANT, 0, null, 'Variant'],
            [9999, 0, null, ''],
            [null, null, null, ''],
        ];
        foreach ($cases as [$code, $precision, $scale, $name]) {
            $this->assertSame($name, MssqlDatabase::odbcTypeName($code, $precision, $scale), (string) $code);
        }
    }

    public function testMssqlDriverDecimal19AndMoneyShareOID(): void
    {
        $got = MssqlDatabase::fieldTypeName('DECIMAL', 19, 4, true);
        $this->assertSame('Money', $got);
        $this->assertSame(790, MssqlDatabase::catalogTypeToOid($got));

        $got = MssqlDatabase::fieldTypeName('DECIMAL', 10, 4, true);
        $this->assertSame('SmallMoney', $got);
        $this->assertSame(790, MssqlDatabase::catalogTypeToOid($got));

        $got = MssqlDatabase::fieldTypeName('DECIMAL', 18, 2, true);
        $this->assertSame('Decimal', $got);
        $this->assertSame(1700, MssqlDatabase::catalogTypeToOid($got));

        $got = MssqlDatabase::fieldTypeName('NUMERIC', 19, 4, true);
        $this->assertSame('Numeric', $got);
        $this->assertSame(1700, MssqlDatabase::catalogTypeToOid($got));

        $got = MssqlDatabase::fieldTypeName('MONEY', 0, 0, false);
        $this->assertSame('Money', $got);
        $this->assertSame(790, MssqlDatabase::catalogTypeToOid($got));

        $this->assertSame('SmallMoney', MssqlDatabase::fieldTypeName('SMALLMONEY', 0, 0, false));

        $got = MssqlDatabase::fieldTypeName('HIERARCHYID', 0, 0, false);
        $this->assertSame(17, MssqlDatabase::catalogTypeToOid($got));

        $got = MssqlDatabase::fieldTypeName('GEOGRAPHY', 0, 0, false);
        $this->assertSame(17, MssqlDatabase::catalogTypeToOid($got));

        // Catalog DATA_TYPE "decimal" stays 1700; a query decimal(19,4) does not.
        $this->assertSame(1700, MssqlDatabase::catalogTypeToOid('decimal'));
        $meta = MssqlDatabase::columnFromMeta([
            'name' => 'price',
            'sqlsrv:decl_type' => 'decimal',
            'len' => 19,
            'precision' => 4,
        ]);
        $shaped = MssqlDatabase::assembleRows([$meta], [['19.9900']]);
        $this->assertSame(790, $shaped['fields'][0]['dataTypeID']);
        $this->assertSame(19.99, $shaped['rows'][0]['price']);
    }

    public function testMssqlBigintIsAStringLikeTedious(): void
    {
        $this->assertSame('9007199254740993', MssqlDatabase::value(9007199254740993, MssqlDatabase::SQL_BIGINT));
        $this->assertSame('-1', MssqlDatabase::value(-1, MssqlDatabase::SQL_BIGINT));
        $this->assertSame('42', MssqlDatabase::value('42', MssqlDatabase::SQL_BIGINT));
        $this->assertSame(
            '"9007199254740993"',
            json_encode(MssqlDatabase::value(9007199254740993, MssqlDatabase::SQL_BIGINT)),
        );
    }

    public function testMssqlSmallIntegersAndBits(): void
    {
        $this->assertSame(42, MssqlDatabase::value(42, MssqlDatabase::SQL_INTEGER));
        $this->assertIsInt(MssqlDatabase::value(42, MssqlDatabase::SQL_INTEGER));
        $this->assertSame(7, MssqlDatabase::value(7, MssqlDatabase::SQL_SMALLINT));
        $this->assertSame(255, MssqlDatabase::value(255, MssqlDatabase::SQL_TINYINT));
        $this->assertSame(true, MssqlDatabase::value(true, MssqlDatabase::SQL_BIT));
        $this->assertSame(false, MssqlDatabase::value(0, MssqlDatabase::SQL_BIT));
    }

    public function testMssqlVariantDecimalIsANumber(): void
    {
        $this->assertSame(4.5, MssqlDatabase::value('4.50', MssqlDatabase::SQL_SS_VARIANT));
        $this->assertSame(-0.5, MssqlDatabase::value('-0.5', MssqlDatabase::SQL_SS_VARIANT));
        $this->assertSame(1.2345, MssqlDatabase::value('1.2345', MssqlDatabase::SQL_SS_VARIANT));
        $this->assertSame('4.5', json_encode(MssqlDatabase::value('4.50', MssqlDatabase::SQL_SS_VARIANT)));
        $this->assertSame(1, MssqlDatabase::value(1, MssqlDatabase::SQL_SS_VARIANT));
        $this->assertSame('two', MssqlDatabase::value('two', MssqlDatabase::SQL_SS_VARIANT));
        $this->assertSame(true, MssqlDatabase::value(true, MssqlDatabase::SQL_SS_VARIANT));
        $this->assertNull(MssqlDatabase::value(null, MssqlDatabase::SQL_SS_VARIANT));
        // pdo_sqlsrv returns variant decimal text as a string.
        $this->assertSame(4.5, MssqlDatabase::value('4.50', MssqlDatabase::SQL_SS_VARIANT));
    }

    public function testMssqlDecimalsMoneyAndFloatsAreJSNumbers(): void
    {
        $this->assertSame(20, MssqlDatabase::value('20.00', MssqlDatabase::SQL_DECIMAL));
        $this->assertIsInt(MssqlDatabase::value('20.00', MssqlDatabase::SQL_DECIMAL));
        $this->assertSame('20', json_encode(MssqlDatabase::value('20.00', MssqlDatabase::SQL_DECIMAL)));
        $this->assertSame(20.5, MssqlDatabase::value('20.50', MssqlDatabase::SQL_NUMERIC));
        $this->assertSame(19.99, MssqlDatabase::value('19.9900', MssqlDatabase::SQL_DECIMAL));
        $this->assertSame(2, MssqlDatabase::value(2.0, MssqlDatabase::SQL_FLOAT));
        $this->assertIsInt(MssqlDatabase::value(2.0, MssqlDatabase::SQL_FLOAT));
        $this->assertSame(0.5, MssqlDatabase::value(0.5, MssqlDatabase::SQL_REAL));
        $this->assertSame(1e300, MssqlDatabase::value(1e300, MssqlDatabase::SQL_FLOAT));
        $this->assertIsFloat(MssqlDatabase::value(1e300, MssqlDatabase::SQL_FLOAT));
    }

    public function testMssqlDatetimesAreUTCISOStringsWithMsTruncated(): void
    {
        $this->assertSame(
            '2024-01-02T10:11:12.123Z',
            MssqlDatabase::value('2024-01-02 10:11:12.1239990', MssqlDatabase::SQL_TYPE_TIMESTAMP),
        );
        $this->assertSame(
            '2024-01-02T10:11:12.007Z',
            MssqlDatabase::value('2024-01-02 10:11:12.007', MssqlDatabase::SQL_TYPE_TIMESTAMP),
        );
    }

    public function testMssqlDatetimeOffsetIsRenderedAsTheUTCInstant(): void
    {
        $this->assertSame(
            '2024-01-02T15:11:12.000Z',
            MssqlDatabase::value('2024-01-02 10:11:12.0000000 -05:00', MssqlDatabase::SQL_SS_TIMESTAMP_OFFSET),
        );
    }

    public function testMssqlDateAndTimeFollowTediousUseUTC(): void
    {
        $this->assertSame('2024-07-04T00:00:00.000Z', MssqlDatabase::value('2024-07-04', MssqlDatabase::SQL_TYPE_DATE));
        $this->assertSame('1970-01-01T10:11:12.500Z', MssqlDatabase::value('10:11:12.5000000', MssqlDatabase::SQL_SS_TIME2));
    }

    public function testMssqlGuidsAreUpperCaseStrings(): void
    {
        $guid = '6f9619ff-8b86-d011-b42d-00c04fc964ff';
        $this->assertSame('6F9619FF-8B86-D011-B42D-00C04FC964FF', MssqlDatabase::value($guid, MssqlDatabase::SQL_GUID));
    }

    public function testMssqlBinaryColumnsSerialiseLikeNodeBuffers(): void
    {
        $this->assertSame(
            ['type' => 'Buffer', 'data' => [0, 1]],
            MssqlDatabase::value("\x00\x01", MssqlDatabase::SQL_VARBINARY),
        );
        $this->assertSame(
            ['type' => 'Buffer', 'data' => [255]],
            MssqlDatabase::value("\xff", MssqlDatabase::SQL_BINARY),
        );
        $image = MssqlDatabase::value("\x01", MssqlDatabase::SQL_LONGVARBINARY);
        $this->assertSame([1], $image['data']);
        $udt = MssqlDatabase::value("\xe6\x10\x00\x00", MssqlDatabase::SQL_SS_UDT);
        $this->assertSame('Buffer', $udt['type']);
        $encoded = json_encode($udt);
        $this->assertTrue(
            $encoded === '{"type":"Buffer","data":[230,16,0,0]}'
            || $encoded === '{"data":[230,16,0,0],"type":"Buffer"}',
        );
    }

    public function testMssqlStringsAndNullsPassThrough(): void
    {
        $this->assertSame('héllo', MssqlDatabase::value('héllo', MssqlDatabase::SQL_WVARCHAR));
        $this->assertSame('<a/>', MssqlDatabase::value('<a/>', MssqlDatabase::SQL_SS_XML));
        $this->assertNull(MssqlDatabase::value(null, MssqlDatabase::SQL_INTEGER));
        $this->assertNull(MssqlDatabase::value(null, null));
    }

    public function testMssqlUntypedValuesFallBackOnPhpType(): void
    {
        $this->assertSame(true, MssqlDatabase::value(true, null));
        $this->assertSame(3, MssqlDatabase::value(3, null));
        $this->assertSame('x', MssqlDatabase::value('x', null));
        $this->assertSame('1.50', MssqlDatabase::value('1.50', null));
    }

    public function testMssqlRunQueryShapesFieldsAndRowsLikeNode(): void
    {
        $guid = '6f9619ff-8b86-d011-b42d-00c04fc964ff';
        $result = MssqlDatabase::assembleRows(
            [
                ['name' => 'id', 'driverType' => 'BIGINT'],
                ['name' => 'amount', 'driverType' => 'DECIMAL', 'precision' => 18, 'scale' => 2, 'hasPrec' => true],
                ['name' => 'price', 'driverType' => 'DECIMAL', 'precision' => 19, 'scale' => 4, 'hasPrec' => true],
                ['name' => 'name', 'driverType' => 'NVARCHAR'],
                ['name' => 'created', 'driverType' => 'DATETIME'],
                ['name' => 'active', 'driverType' => 'BIT'],
                ['name' => 'uid', 'driverType' => 'UNIQUEIDENTIFIER'],
                ['name' => 'blob', 'driverType' => 'VARBINARY'],
            ],
            [
                [
                    1,
                    '20.00',
                    '9.9900',
                    'alice',
                    '2024-01-02 10:11:12',
                    true,
                    $guid,
                    "\x00\x01",
                ],
                [2, null, null, 'bob', null, false, null, null],
            ],
        );
        $this->assertSame([
            ['name' => 'id', 'dataTypeID' => 20],
            ['name' => 'amount', 'dataTypeID' => 1700],
            ['name' => 'price', 'dataTypeID' => 790],
            ['name' => 'name', 'dataTypeID' => 1043],
            ['name' => 'created', 'dataTypeID' => 1114],
            ['name' => 'active', 'dataTypeID' => 16],
            ['name' => 'uid', 'dataTypeID' => 2950],
            ['name' => 'blob', 'dataTypeID' => 17],
        ], $result['fields']);
        $this->assertSame([
            [
                'id' => '1',
                'amount' => 20,
                'price' => 9.99,
                'name' => 'alice',
                'created' => '2024-01-02T10:11:12.000Z',
                'active' => true,
                'uid' => '6F9619FF-8B86-D011-B42D-00C04FC964FF',
                'blob' => ['type' => 'Buffer', 'data' => [0, 1]],
            ],
            [
                'id' => '2',
                'amount' => null,
                'price' => null,
                'name' => 'bob',
                'created' => null,
                'active' => false,
                'uid' => null,
                'blob' => null,
            ],
        ], $result['rows']);
        $this->assertNotFalse(json_encode($result));
    }

    public function testMssqlDuplicateColumnNamesCollectIntoArrays(): void
    {
        $result = MssqlDatabase::assembleRows(
            [
                ['name' => 'a', 'driverType' => 'INT'],
                ['name' => 'a', 'driverType' => 'NVARCHAR'],
                ['name' => 'b', 'driverType' => 'INT'],
            ],
            [[1, 'x', 2], [3, 'y', 4]],
        );
        $this->assertSame([
            ['name' => 'a', 'dataTypeID' => 1043],
            ['name' => 'b', 'dataTypeID' => 23],
        ], $result['fields']);
        $this->assertSame([
            ['a' => [1, 'x'], 'b' => 2],
            ['a' => [3, 'y'], 'b' => 4],
        ], $result['rows']);
    }

    public function testMssqlEmptyColumnNameIsKeptLikeNode(): void
    {
        $result = MssqlDatabase::assembleRows(
            [['name' => '', 'driverType' => 'INT']],
            [[1]],
        );
        $this->assertSame([
            'fields' => [['name' => '', 'dataTypeID' => 23]],
            'rows' => [['' => 1]],
        ], $result);
    }

    public function testMssqlEmptyResultSet(): void
    {
        $result = MssqlDatabase::assembleRows([], []);
        $this->assertSame([], $result['fields']);
        $this->assertSame([], $result['rows']);
    }

    public function testMssqlWithoutTypeCodesFallsBackToPhpTypes(): void
    {
        $result = MssqlDatabase::assembleRows(
            [
                ['name' => 'd', 'driverType' => ''],
                ['name' => 'n', 'driverType' => ''],
            ],
            [['2024-01-02T00:00:00.000Z', 1.5]],
        );
        $this->assertSame([
            ['d' => '2024-01-02T00:00:00.000Z', 'n' => 1.5],
        ], $result['rows']);
        $this->assertSame([
            ['name' => 'd', 'dataTypeID' => 1043],
            ['name' => 'n', 'dataTypeID' => 1043],
        ], $result['fields']);
    }

    public function testMssqlGeographyStaysRawBytes(): void
    {
        $payload = hex2bin('e6100000010c');
        $result = MssqlDatabase::assembleRows(
            [
                ['name' => 'seq', 'driverType' => 'INT'],
                ['name' => 'shape', 'driverType' => 'GEOGRAPHY'],
                ['name' => 'node', 'driverType' => 'HIERARCHYID'],
            ],
            [[1, $payload, "\x58"]],
        );
        $this->assertSame([
            ['name' => 'seq', 'dataTypeID' => 23],
            ['name' => 'shape', 'dataTypeID' => 17],
            ['name' => 'node', 'dataTypeID' => 17],
        ], $result['fields']);
        $shape = $result['rows'][0]['shape'];
        $this->assertIsArray($shape);
        $this->assertSame('Buffer', $shape['type']);
        $this->assertSame([0xe6, 0x10, 0x00, 0x00, 0x01, 0x0c], $shape['data']);
        $this->assertArrayNotHasKey('x', $shape);
        $this->assertArrayNotHasKey('y', $shape);
        $this->assertArrayNotHasKey('lat', $shape);
    }

    public function testMssqlForeignKeysAlwaysEmpty(): void
    {
        $keys = new MssqlDatabase()->getForeignKeys('dbo', 't', 'id');
        $this->assertSame([], $keys);
    }

    public function testMssqlInformationSchemaSQL(): void
    {
        $this->assertTrue($this->stringsContainsAll(
            MssqlDatabase::schemasSql(),
            'FROM INFORMATION_SCHEMA.SCHEMATA',
            "SCHEMA_NAME != 'INFORMATION_SCHEMA'",
        ));
        $dbo = MssqlDatabase::tablesSql('dbo');
        $sales = MssqlDatabase::tablesSql('sales');
        $this->assertTrue($this->stringsContainsAll($dbo, "WHERE TABLE_SCHEMA = 'dbo'", "AND TABLE_TYPE = 'BASE TABLE'"));
        $this->assertTrue($this->stringsContainsAll($sales, "WHERE TABLE_SCHEMA = 'sales'", "AND TABLE_TYPE = 'BASE TABLE'"));
        $cols = MssqlDatabase::columnsSql('dbo', 'orders');
        $this->assertTrue($this->stringsContainsAll(
            $cols,
            "WHERE TABLE_SCHEMA = 'dbo'",
            "AND TABLE_NAME = 'orders'",
            'ORDER BY ORDINAL_POSITION',
        ));
        $info = MssqlDatabase::columnInfoSql('dbo', 'orders');
        $this->assertTrue($this->stringsContainsAll(
            $info,
            'COLUMN_NAME as columnName',
            'DATA_TYPE as fieldType',
            'ORDINAL_POSITION as sortNumber',
            "WHERE TABLE_SCHEMA = 'dbo'",
            "AND TABLE_NAME = 'orders'",
        ));
    }

    public function testMssqlSchemaColumnInfoMapsDataTypes(): void
    {
        $got = MssqlDatabase::tableColumnInfo('dbo', 'orders', [
            ['columnName' => 'id', 'fieldType' => 'bigint'],
            ['columnName' => 'price', 'fieldType' => 'money'],
            ['columnName' => 'shape', 'fieldType' => 'geography'],
            ['columnName' => 'amount', 'fieldType' => 'decimal'],
        ]);
        $this->assertSame([
            'tableName' => 'dbo.orders',
            'displayName' => 'dbo.orders',
            'columns' => [
                ['columnName' => 'id', 'displayName' => 'id', 'dataTypeID' => 20, 'fieldType' => 'bigint'],
                ['columnName' => 'price', 'displayName' => 'price', 'dataTypeID' => 790, 'fieldType' => 'money'],
                ['columnName' => 'shape', 'displayName' => 'shape', 'dataTypeID' => 17, 'fieldType' => 'geography'],
                ['columnName' => 'amount', 'displayName' => 'amount', 'dataTypeID' => 1700, 'fieldType' => 'decimal'],
            ],
        ], $got);
        $encoded = json_encode($got);
        foreach (['"tableName"', '"displayName"', '"columnName"', '"dataTypeID"', '"fieldType"'] as $key) {
            $this->assertStringContainsString($key, $encoded);
        }
        $empty = MssqlDatabase::tableColumnInfo('dbo', 'orders', []);
        $this->assertSame('dbo.orders', $empty['tableName']);
        $this->assertSame([], $empty['columns']);
    }

    public function testMssqlIdentityDeclTypeNormalizesToBaseType(): void
    {
        $intMeta = MssqlDatabase::columnFromMeta(['name' => 'id', 'sqlsrv:decl_type' => 'int identity', 'len' => 10, 'precision' => 0]);
        $bigMeta = MssqlDatabase::columnFromMeta(['name' => 'big_id', 'sqlsrv:decl_type' => 'bigint identity', 'len' => 19, 'precision' => 0]);
        $decMeta = MssqlDatabase::columnFromMeta(['name' => 'dec_id', 'sqlsrv:decl_type' => 'decimal() identity', 'len' => 18, 'precision' => 0]);

        $shaped = MssqlDatabase::assembleRows([$intMeta, $bigMeta, $decMeta], [['7', '9007199254740993', '42']]);
        $this->assertSame([
            ['name' => 'id', 'dataTypeID' => 23],
            ['name' => 'big_id', 'dataTypeID' => 20],
            ['name' => 'dec_id', 'dataTypeID' => 1700],
        ], $shaped['fields']);
        $this->assertSame([
            ['id' => 7, 'big_id' => '9007199254740993', 'dec_id' => 42],
        ], $shaped['rows']);
    }

    public function testMssqlPdoQueryRewritesVariantColumnsAndSkipsNonVariantQueries(): void
    {
        $queries = [];
        $nonVariantStmt = $this->pdoStatement(
            [
                ['name' => 'seq', 'sqlsrv:decl_type' => 'int', 'len' => 10, 'precision' => 0],
                ['name' => 'doc_xml', 'sqlsrv:decl_type' => 'xml', 'len' => 0, 'precision' => 0],
                ['name' => 'place', 'sqlsrv:decl_type' => 'geography', 'len' => 0, 'precision' => 0],
            ],
            [['1', '<a>1</a>', "\xe6\x10\x00\x00"]],
        );
        $db = $this->mssqlWithPdo(function (string $sql) use (&$queries, $nonVariantStmt): PDOStatement {
            $queries[] = $sql;

            return $nonVariantStmt;
        });

        $plain = $db->query('SELECT seq, doc_xml, place FROM [dbo].[coverage_native]');
        $this->assertCount(1, $queries);
        $this->assertSame(1, $plain['rows'][0]['seq']);
        $this->assertSame('<a>1</a>', $plain['rows'][0]['doc_xml']);
        $this->assertSame(['type' => 'Buffer', 'data' => [0xe6, 0x10, 0x00, 0x00]], $plain['rows'][0]['place']);

        $queries = [];
        $initialStmt = $this->pdoStatement(
            [
                ['name' => 'seq', 'sqlsrv:decl_type' => 'int', 'len' => 10, 'precision' => 0],
                ['name' => 'variant', 'sqlsrv:decl_type' => 'sql_variant', 'len' => 0, 'precision' => 0],
            ],
            [
                ['1', '1'],
                ['2', 'two'],
                ['3', '2024-02-01'],
                ['4', '4.50'],
                ['5', null],
                ['6', '1'],
                ['7', '42'],
                ['8', '9007199254740993'],
            ],
        );
        $wrappedStmt = $this->pdoStatement(
            [],
            [
                ['1', 'int', '1'],
                ['2', 'varchar', 'two'],
                ['3', 'date', '2024-02-01'],
                ['4', 'decimal', '4.50'],
                ['5', null, null],
                ['6', 'bit', '1'],
                ['7', 'varchar', '42'],
                ['8', 'bigint', '9007199254740993'],
            ],
        );
        $db = $this->mssqlWithPdo(function (string $sql) use (&$queries, $initialStmt, $wrappedStmt): PDOStatement {
            $queries[] = $sql;
            if (count($queries) === 1) {
                return $initialStmt;
            }
            if (! str_contains($sql, 'OFFSET 0 ROWS')) {
                $err = new PDOException('The ORDER BY clause is invalid in subqueries');
                $err->errorInfo = ['42000', 1033, 'The ORDER BY clause is invalid in subqueries'];
                throw $err;
            }

            return $wrappedStmt;
        });

        $got = $db->query('SELECT seq, variant FROM [dbo].[coverage_native] ORDER BY seq');
        $this->assertCount(3, $queries);
        $this->assertSame([
            ['name' => 'seq', 'dataTypeID' => 23],
            ['name' => 'variant', 'dataTypeID' => 1043],
        ], $got['fields']);
        $this->assertSame([
            ['seq' => 1, 'variant' => 1],
            ['seq' => 2, 'variant' => 'two'],
            ['seq' => 3, 'variant' => '2024-02-01T00:00:00.000Z'],
            ['seq' => 4, 'variant' => 4.5],
            ['seq' => 5, 'variant' => null],
            ['seq' => 6, 'variant' => true],
            ['seq' => 7, 'variant' => '42'],
            ['seq' => 8, 'variant' => '9007199254740993'],
        ], $got['rows']);
    }

    public function testMssqlPdoVariantFallbackAndTimeoutRethrow(): void
    {
        $meta = [['name' => 'v', 'sqlsrv:decl_type' => 'sql_variant', 'len' => 0, 'precision' => 0]];
        $calls = 0;
        $db = $this->mssqlWithPdo(function () use (&$calls, $meta): PDOStatement {
            $calls++;
            if ($calls === 1) {
                return $this->pdoStatement($meta, [['.50']]);
            }
            $err = new PDOException('Incorrect syntax near the keyword WITH');
            $err->errorInfo = ['42000', 156, 'Incorrect syntax near the keyword WITH'];
            throw $err;
        });
        $fallback = $db->query('WITH cte AS (SELECT CAST(0.50 AS sql_variant) AS v) SELECT v FROM cte');
        $this->assertSame(3, $calls);
        $this->assertSame([['v' => 0.5]], $fallback['rows']);

        $calls = 0;
        $timeoutDb = $this->mssqlWithPdo(function () use (&$calls, $meta): PDOStatement {
            $calls++;
            if ($calls === 1) {
                return $this->pdoStatement($meta, [['1']]);
            }
            $err = new PDOException('Query timeout expired');
            $err->errorInfo = ['HYT00', 0, 'Query timeout expired'];
            throw $err;
        });
        $this->expectException(PDOException::class);
        $timeoutDb->query('SELECT CAST(1 AS sql_variant) AS v');
    }

    /**
     * @param  array<int, array<string, mixed>>  $meta
     * @param  array<int, array<int, mixed>>  $rows
     */
    private function pdoStatement(array $meta, array $rows): PDOStatement
    {
        $stmt = $this->createStub(PDOStatement::class);
        $stmt->method('columnCount')->willReturn(count($meta) ?: count($rows[0] ?? []));
        $stmt->method('getColumnMeta')->willReturnCallback(static fn(int $i): array|false => $meta[$i] ?? false);
        $stmt->method('fetchAll')->willReturn($rows);
        $stmt->method('closeCursor')->willReturn(true);

        return $stmt;
    }

    /** @param  callable(string): PDOStatement  $onQuery */
    private function mssqlWithPdo(callable $onQuery): MssqlDatabase
    {
        $pdo = new class ($onQuery) extends PDO {
            /** @var callable(string): PDOStatement */
            private $onQuery;

            /** @param  callable(string): PDOStatement  $onQuery */
            public function __construct(callable $onQuery)
            {
                $this->onQuery = $onQuery;
            }

            public function query(string $query, ?int $fetchMode = null, mixed ...$fetchModeArgs): PDOStatement
            {
                return ($this->onQuery)($query);
            }
        };
        $db = new MssqlDatabase();
        new ReflectionProperty(MssqlDatabase::class, 'connection')->setValue($db, $pdo);

        return $db;
    }

    private function stringsContainsAll(string $haystack, string ...$parts): bool
    {
        return array_all($parts, fn(string $part): bool => str_contains($haystack, $part));
    }
}
