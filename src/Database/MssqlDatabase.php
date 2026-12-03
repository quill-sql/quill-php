<?php

declare(strict_types=1);

namespace Quill\Database;

use Odbc\Connection;
use Odbc\Result;
use PDO;
use PDOException;
use PDOStatement;
use Quill\Exception\ConfigurationException;
use Quill\Exception\ConnectionException;
use Quill\Exception\QueryException;
use Quill\Helpers\Temporal;
use Quill\Helpers\TypeConverter;

/**
 * SQL Server via pdo_sqlsrv, or the odbc extension with the Microsoft ODBC
 * driver when pdo_sqlsrv is not installed. Both hand cells back as strings.
 *
 * Output follows JSON.stringify of a tedious recordset (useUTC true):
 *   - bigint → string; int/smallint/tinyint → int; bit → bool
 *   - decimal/numeric/money/float/real → JS numbers (TypeConverter::jsNumber)
 *   - date, datetime, datetime2, smalldatetime, datetimeoffset, time → `YYYY-MM-DDTHH:MM:SS.mmmZ`,
 *     sub-millisecond digits truncated; datetimeoffset is the UTC instant;
 *     time is rendered on 1970-01-01
 *   - uniqueidentifier → upper-case GUID string
 *   - binary/varbinary/image and CLR UDTs (geography, geometry, hierarchyid)
 *     → Node Buffer JSON with dataTypeID 17; never decoded into point objects
 *   - duplicate column names collapse into one key whose value is a list
 *
 * fields[].dataTypeID comes from the mssql TYPES name through Node's switch.
 * ODBC reports money as DECIMAL(19,4) and smallmoney as DECIMAL(10,4), so a
 * user decimal(19,4) also lands on OID 790. Catalog column info uses
 * INFORMATION_SCHEMA.DATA_TYPE, where decimal(19,4) stays 1700.
 */
class MssqlDatabase extends AbstractDatabase
{
    public const int DEFAULT_PORT = 1433;
    public const int LOGIN_TIMEOUT_SECONDS = 15;
    public const int QUERY_TIMEOUT_SECONDS = 15;
    /** Bytes the ODBC extension will read for xml, ntext, image, and CLR UDTs. */
    public const int ODBC_LONG_READ_LEN = 10485760;
    public const int DEFAULT_OID = 1043;
    public const int UDT_DATA_TYPE_ID = 17;

    public const int SQL_CHAR = 1;
    public const int SQL_NUMERIC = 2;
    public const int SQL_DECIMAL = 3;
    public const int SQL_INTEGER = 4;
    public const int SQL_SMALLINT = 5;
    public const int SQL_FLOAT = 6;
    public const int SQL_REAL = 7;
    public const int SQL_DOUBLE = 8;
    public const int SQL_DATE = 9;
    public const int SQL_TIME = 10;
    public const int SQL_TIMESTAMP = 11;
    public const int SQL_VARCHAR = 12;
    public const int SQL_TYPE_DATE = 91;
    public const int SQL_TYPE_TIME = 92;
    public const int SQL_TYPE_TIMESTAMP = 93;
    public const int SQL_LONGVARCHAR = -1;
    public const int SQL_BINARY = -2;
    public const int SQL_VARBINARY = -3;
    public const int SQL_LONGVARBINARY = -4;
    public const int SQL_BIGINT = -5;
    public const int SQL_TINYINT = -6;
    public const int SQL_BIT = -7;
    public const int SQL_WCHAR = -8;
    public const int SQL_WVARCHAR = -9;
    public const int SQL_WLONGVARCHAR = -10;
    public const int SQL_GUID = -11;
    public const int SQL_SS_VARIANT = -150;
    public const int SQL_SS_UDT = -151;
    public const int SQL_SS_XML = -152;
    public const int SQL_SS_TIME2 = -154;
    public const int SQL_SS_TIMESTAMP_OFFSET = -155;

    protected const string SCHEMA_KEY = 'SCHEMA_NAME';

    protected const string TABLE_KEY = 'TABLE_NAME';

    protected const string TABLE_SCHEMA_KEY = 'TABLE_SCHEMA';

    protected const string COLUMN_KEY = 'COLUMN_NAME';

    private const string DECIMAL_TEXT = '/^-?(?:\d+(?:\.\d+)?|\.\d+)$/';

    /** Node's mssqlDataTypeToPostgresOID switch, lower-cased keys. */
    private const array DATATYPE_MAP = [
        'bigint' => 20, 'int' => 23, 'smallint' => 21, 'tinyint' => 21,
        'decimal' => 1700, 'numeric' => 1700, 'money' => 790, 'smallmoney' => 790,
        'float' => 701, 'real' => 700, 'bit' => 16,
        'char' => 1042, 'varchar' => 1043, 'text' => 25, 'nchar' => 1042, 'nvarchar' => 1043, 'ntext' => 25,
        'binary' => 17, 'varbinary' => 17, 'image' => 17,
        'date' => 1082, 'datetime' => 1114, 'datetime2' => 1114, 'smalldatetime' => 1114,
        'time' => 1083, 'datetimeoffset' => 1184,
        'uniqueidentifier' => 2950, 'xml' => 142, 'json' => 114, 'sql_variant' => 1043,
        'geometry' => self::UDT_DATA_TYPE_ID, 'geography' => self::UDT_DATA_TYPE_ID,
    ];

    /** ODBC type code → mssql TYPES name. Money is resolved in odbcTypeName. */
    private const array ODBC_TYPE_NAMES = [
        self::SQL_CHAR => 'Char', self::SQL_VARCHAR => 'VarChar', self::SQL_LONGVARCHAR => 'Text',
        self::SQL_WCHAR => 'NChar', self::SQL_WVARCHAR => 'NVarChar', self::SQL_WLONGVARCHAR => 'NText',
        self::SQL_INTEGER => 'Int', self::SQL_SMALLINT => 'SmallInt', self::SQL_TINYINT => 'TinyInt',
        self::SQL_BIGINT => 'BigInt', self::SQL_BIT => 'Bit',
        self::SQL_FLOAT => 'Float', self::SQL_DOUBLE => 'Float', self::SQL_REAL => 'Real',
        self::SQL_DECIMAL => 'Decimal', self::SQL_NUMERIC => 'Numeric',
        self::SQL_BINARY => 'Binary', self::SQL_VARBINARY => 'VarBinary', self::SQL_LONGVARBINARY => 'Image',
        self::SQL_DATE => 'Date', self::SQL_TYPE_DATE => 'Date',
        self::SQL_TIME => 'Time', self::SQL_TYPE_TIME => 'Time', self::SQL_SS_TIME2 => 'Time',
        self::SQL_TIMESTAMP => 'DateTime', self::SQL_TYPE_TIMESTAMP => 'DateTime',
        self::SQL_SS_TIMESTAMP_OFFSET => 'DateTimeOffset',
        self::SQL_GUID => 'UniqueIdentifier', self::SQL_SS_XML => 'Xml',
        self::SQL_SS_UDT => 'Geography', self::SQL_SS_VARIANT => 'Variant',
    ];

    /** Driver type name → ODBC code. Decimal/money are handled separately. */
    private const array DRIVER_TYPE_ODBC = [
        'BIGINT' => self::SQL_BIGINT, 'INT' => self::SQL_INTEGER, 'SMALLINT' => self::SQL_SMALLINT,
        'TINYINT' => self::SQL_TINYINT, 'BIT' => self::SQL_BIT, 'FLOAT' => self::SQL_FLOAT, 'REAL' => self::SQL_REAL,
        'CHAR' => self::SQL_CHAR, 'VARCHAR' => self::SQL_VARCHAR, 'TEXT' => self::SQL_LONGVARCHAR,
        'NCHAR' => self::SQL_WCHAR, 'NVARCHAR' => self::SQL_WVARCHAR, 'NTEXT' => self::SQL_WLONGVARCHAR,
        'BINARY' => self::SQL_BINARY, 'VARBINARY' => self::SQL_VARBINARY, 'IMAGE' => self::SQL_LONGVARBINARY,
        'DATE' => self::SQL_TYPE_DATE, 'DATETIME' => self::SQL_TYPE_TIMESTAMP, 'DATETIME2' => self::SQL_TYPE_TIMESTAMP,
        'SMALLDATETIME' => self::SQL_TYPE_TIMESTAMP, 'TIME' => self::SQL_SS_TIME2,
        'DATETIMEOFFSET' => self::SQL_SS_TIMESTAMP_OFFSET, 'UNIQUEIDENTIFIER' => self::SQL_GUID,
        'XML' => self::SQL_SS_XML, 'SQL_VARIANT' => self::SQL_SS_VARIANT, 'VARIANT' => self::SQL_SS_VARIANT,
        'GEOGRAPHY' => self::SQL_SS_UDT, 'GEOMETRY' => self::SQL_SS_UDT, 'HIERARCHYID' => self::SQL_SS_UDT, 'UDT' => self::SQL_SS_UDT,
    ];

    private ?PDO $connection = null;

    private ?Connection $odbc = null;

    // ---------------------------------------------------------------- config

    /**
     * `mssql://user:password@host:1433/database`. The user is kept as written;
     * the password is percent-decoded (`+` stays `+`, a bad `%` throws). The
     * host is lower-cased. encrypt and trustServerCertificate are both true.
     */
    public static function formatConfig(string $connectionString): array
    {
        $url = parse_url(trim($connectionString));
        if ($url === false || strcasecmp($url['scheme'] ?? '', 'mssql') !== 0) {
            throw new ConfigurationException(sprintf('invalid mssql connection string "%s"', $connectionString));
        }
        $password = $url['pass'] ?? '';
        if (preg_match('/%(?![0-9a-fA-F]{2})/', $password)) {
            throw new ConfigurationException('invalid mssql password: invalid URL escape');
        }
        $port = $url['port'] ?? self::DEFAULT_PORT;
        if ($port < 0 || $port > 65535) {
            throw new ConfigurationException(sprintf('invalid mssql port "%s"', $port));
        }

        return [
            'server' => strtolower(trim($url['host'] ?? '', '[]')),
            'user' => $url['user'] ?? '',
            'password' => rawurldecode($password),
            'database' => ltrim($url['path'] ?? '', '/'),
            'port' => $port ?: self::DEFAULT_PORT,
            'encrypt' => true,
            'trustServerCertificate' => true,
            'options' => ['encrypt' => true, 'trustServerCertificate' => true],
        ];
    }

    /** PDO sqlsrv DSN. User and password are PDO constructor arguments, not DSN fields. */
    public static function dsn(array $config): string
    {
        [$host, $port, $database, $encrypt, $trust] = self::connectionParts($config);
        $parts = ['Server=' . $host . ',' . $port];
        if ($database !== '') {
            $parts[] = 'Database=' . $database;
        }
        $parts[] = 'LoginTimeout=' . self::LOGIN_TIMEOUT_SECONDS;
        $parts[] = 'Encrypt=' . ($encrypt ? 'true' : 'false');
        $parts[] = 'TrustServerCertificate=' . ($trust ? 'true' : 'false');

        return 'sqlsrv:' . implode(';', $parts);
    }

    /** ODBC connection string. UID/PWD are in the string because PDO_ODBC ignores the constructor credentials. */
    public static function odbcDsn(array $config, string $driver): string
    {
        [$host, $port, $database, $encrypt, $trust] = self::connectionParts($config);
        $parts = ['Driver={' . str_replace('}', '}}', $driver) . '}', 'Server=' . $host . ',' . $port];
        if ($database !== '') {
            $parts[] = 'Database=' . self::odbcAttribute($database);
        }
        if (($config['user'] ?? '') !== '') {
            $parts[] = 'UID=' . self::odbcAttribute((string) $config['user']);
        }
        if (array_key_exists('password', $config)) {
            $parts[] = 'PWD=' . self::odbcAttribute((string) $config['password']);
        }
        $parts[] = 'LoginTimeout=' . self::LOGIN_TIMEOUT_SECONDS;
        $parts[] = 'Encrypt=' . ($encrypt ? 'yes' : 'no');
        $parts[] = 'TrustServerCertificate=' . ($trust ? 'yes' : 'no');

        return 'odbc:' . implode(';', $parts);
    }

    /** @return array<string, string> driver name => driver name, read from odbcinst.ini */
    public static function installedOdbcDrivers(): array
    {
        $paths = ['/opt/homebrew/etc/odbcinst.ini', '/usr/local/etc/odbcinst.ini', '/etc/odbcinst.ini'];
        $sysini = getenv('ODBCSYSINI');
        if (is_string($sysini) && $sysini !== '') {
            array_unshift($paths, rtrim($sysini, '/') . '/odbcinst.ini');
        }

        $names = [];
        foreach ($paths as $path) {
            $ini = is_readable($path) ? @parse_ini_file($path, true, INI_SCANNER_RAW) : false;
            foreach (array_keys($ini ?: []) as $section) {
                if (strcasecmp((string) $section, 'ODBC Drivers') !== 0) {
                    $names[$section] = (string) $section;
                }
            }
        }

        return $names;
    }

    /** @param array<string, string>|null $installed */
    public static function preferredOdbcDriver(?array $installed = null): string
    {
        $installed ??= self::installedOdbcDrivers();
        foreach (['ODBC Driver 18 for SQL Server', 'ODBC Driver 17 for SQL Server', 'ODBC Driver 13 for SQL Server'] as $name) {
            if (isset($installed[$name])) {
                return $name;
            }
        }
        foreach ($installed as $name) {
            if (stripos($name, 'SQL Server') !== false) {
                return $name;
            }
        }
        throw new ConnectionException('No Microsoft ODBC Driver for SQL Server is installed. Install msodbcsql18, or install pdo_sqlsrv.');
    }

    /** Brace-quote ODBC attribute values containing ; { }. */
    public static function odbcAttribute(string $value): string
    {
        return preg_match('/[;{}]/', $value) ? '{' . str_replace('}', '}}', $value) . '}' : $value;
    }

    // ------------------------------------------------------------ connection

    public function connect(array $config): void
    {
        $user = (string) ($config['user'] ?? '');
        $password = (string) ($config['password'] ?? '');

        if (extension_loaded('pdo_sqlsrv')) {
            $this->connection = new PDO(self::dsn($config), $user, $password, [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]);
            if (defined('PDO::SQLSRV_ATTR_QUERY_TIMEOUT')) {
                $this->connection->setAttribute(constant('PDO::SQLSRV_ATTR_QUERY_TIMEOUT'), self::QUERY_TIMEOUT_SECONDS);
            }
            if (defined('PDO::SQLSRV_ATTR_ENCODING') && defined('PDO::SQLSRV_ENCODING_UTF8')) {
                $this->connection->setAttribute(constant('PDO::SQLSRV_ATTR_ENCODING'), constant('PDO::SQLSRV_ENCODING_UTF8'));
            }
            if (defined('PDO::SQLSRV_ATTR_FORMAT_DECIMALS')) {
                $this->connection->setAttribute(constant('PDO::SQLSRV_ATTR_FORMAT_DECIMALS'), true);
            }

            return;
        }

        if (! function_exists('odbc_connect')) {
            throw new ConnectionException('pdo_sqlsrv or the odbc extension is required to connect to SQL Server. Install the Microsoft Drivers for PHP for SQL Server, or enable ODBC with the Microsoft ODBC Driver.');
        }

        // PDO_ODBC binds columns to SQL_DESC_DISPLAY_SIZE bytes, which SQL Server
        // reports as 0 for xml/ntext/image/CLR types, so its fetch fails with
        // SQLSTATE 01004. The odbc extension reads those with SQLGetData instead.
        ini_set('odbc.defaultlrl', (string) self::ODBC_LONG_READ_LEN);
        ini_set('odbc.defaultbinmode', (string) ODBC_BINMODE_RETURN);
        $dsn = substr(self::odbcDsn($config, self::preferredOdbcDriver()), strlen('odbc:'));
        $connection = @odbc_connect($dsn, $user, $password, SQL_CUR_USE_DRIVER);
        if ($connection === false) {
            throw new ConnectionException(odbc_errormsg() ?: 'ODBC connection failed', fields: ['code' => odbc_error()]);
        }

        $this->odbc = $connection;
    }

    public function disconnect(): void
    {
        if ($this->odbc instanceof Connection) {
            odbc_close($this->odbc);
        }
        $this->odbc = null;
        $this->connection = null;
    }

    public function query(string $query): array
    {
        if ($this->odbc instanceof Connection) {
            return $this->queryOdbc($query);
        }
        if (! $this->connection instanceof PDO) {
            throw new ConnectionException('MSSQL Query Error: not connected');
        }
        $stmt = $this->connection->query($query);
        if ($stmt === false || $stmt->columnCount() === 0) {
            return ['fields' => [], 'rows' => []];
        }
        $columns = [];
        for ($i = 0; $i < $stmt->columnCount(); $i++) {
            $meta = $stmt->getColumnMeta($i);
            if ($meta === false) {
                throw new QueryException('MSSQL Query Error: column metadata unavailable');
            }
            $columns[] = self::columnFromMeta($meta);
        }

        $rawRows = $stmt->fetchAll(PDO::FETCH_NUM);
        $stmt->closeCursor();

        if ($rawRows !== [] && self::hasVariantColumn($columns)) {
            $plan = self::odbcFetchPlan($columns);
            if ($plan !== null) {
                $rewritten = $this->tryQueryPdo(self::odbcWrappedSql($query, $plan['parts'], false))
                    ?? $this->tryQueryPdo(self::odbcWrappedSql($query, $plan['parts'], true));
                if ($rewritten instanceof PDOStatement) {
                    $fetched = $rewritten->fetchAll(PDO::FETCH_NUM);
                    $rewritten->closeCursor();

                    return self::assembleRows($columns, self::applyFetchSlots(count($columns), $plan['slots'], $fetched), true);
                }
            }
        }

        return self::assembleRows($columns, $rawRows);
    }

    // --------------------------------------------------------------- catalog

    public static function schemasSql(): string
    {
        return "SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA \n    WHERE SCHEMA_NAME != 'INFORMATION_SCHEMA'";
    }

    public static function tablesSql(string $schema): string
    {
        return "\n      SELECT TABLE_NAME, TABLE_SCHEMA \n      FROM INFORMATION_SCHEMA.TABLES \n      WHERE TABLE_SCHEMA = '{$schema}' \n      AND TABLE_TYPE = 'BASE TABLE'\n    ";
    }

    public static function columnsSql(string $schemaName, string $tableName): string
    {
        return "\n    SELECT COLUMN_NAME \n    FROM INFORMATION_SCHEMA.COLUMNS \n    WHERE TABLE_SCHEMA = '{$schemaName}' \n    AND TABLE_NAME = '{$tableName}' \n    ORDER BY ORDINAL_POSITION\n  ";
    }

    public static function columnInfoSql(string $schemaName, string $tableName): string
    {
        return "\n        SELECT \n          COLUMN_NAME as columnName,\n          DATA_TYPE as fieldType,\n          ORDINAL_POSITION as sortNumber\n        FROM INFORMATION_SCHEMA.COLUMNS \n        WHERE TABLE_SCHEMA = '{$schemaName}' \n        AND TABLE_NAME = '{$tableName}'\n        ORDER BY ORDINAL_POSITION\n      ";
    }

    // ----------------------------------------------------------------- types

    public static function catalogTypeToOid(string $typeName): int
    {
        return self::DATATYPE_MAP[strtolower($typeName)] ?? self::DEFAULT_OID;
    }

    /** ODBC type code plus precision/scale → mssql TYPES name. DECIMAL(19,4) is Money, DECIMAL(10,4) SmallMoney. */
    public static function odbcTypeName(?int $typeCode, ?int $precision = null, ?int $scale = null): string
    {
        if ($typeCode === self::SQL_DECIMAL && $scale === 4 && ($precision === 19 || $precision === 10)) {
            return $precision === 19 ? 'Money' : 'SmallMoney';
        }

        return $typeCode === null ? '' : (self::ODBC_TYPE_NAMES[$typeCode] ?? '');
    }

    /** Driver type name → TYPES name used for fields[].dataTypeID. */
    public static function fieldTypeName(string $driverType, int $precision = 0, int $scale = 0, bool $hasPrec = false): string
    {
        $upper = strtoupper($driverType);

        return match (true) {
            $upper === 'DECIMAL' || $upper === 'NUMERIC' => self::odbcTypeName(
                $upper === 'NUMERIC' ? self::SQL_NUMERIC : self::SQL_DECIMAL,
                $hasPrec ? $precision : null,
                $hasPrec ? $scale : null,
            ),
            $upper === 'MONEY' => self::odbcTypeName(self::SQL_DECIMAL, 19, 4),
            $upper === 'SMALLMONEY' => self::odbcTypeName(self::SQL_DECIMAL, 10, 4),
            isset(self::DRIVER_TYPE_ODBC[$upper]) => self::odbcTypeName(self::DRIVER_TYPE_ODBC[$upper]),
            default => $driverType,
        };
    }

    /** pdo_sqlsrv getColumnMeta: `len` is the SQL precision and `precision` is the SQL scale. */
    public static function columnFromMeta(array $meta): array
    {
        return self::column((string) ($meta['name'] ?? ''), (string) ($meta['sqlsrv:decl_type'] ?? ''), (int) ($meta['len'] ?? 0), (int) ($meta['precision'] ?? 0));
    }

    /** odbc_field_type name plus precision and scale. A leading SQL_ is stripped. */
    public static function columnFromOdbcField(string $name, string $typeName, int $precision, int $scale): array
    {
        return self::column($name, preg_replace('/^SQL_/i', '', $typeName) ?? $typeName, $precision, $scale);
    }

    private static function column(string $name, string $driverType, int $precision, int $scale): array
    {
        $normalized = preg_replace('/(?:\(\))?\s+identity$/i', '', trim($driverType)) ?? $driverType;
        $upper = strtoupper($normalized);

        return ['name' => $name, 'driverType' => $normalized, 'precision' => $precision, 'scale' => $scale, 'hasPrec' => $upper === 'DECIMAL' || $upper === 'NUMERIC'];
    }

    private static function decodeCode(string $driverType): ?int
    {
        $upper = strtoupper($driverType);

        return match (true) {
            in_array($upper, ['DECIMAL', 'MONEY', 'SMALLMONEY'], true) => self::SQL_DECIMAL,
            $upper === 'NUMERIC' => self::SQL_NUMERIC,
            default => self::DRIVER_TYPE_ODBC[$upper] ?? null,
        };
    }

    // ---------------------------------------------------------------- values

    /** Normalize one cell. A null $typeCode decodes by PHP type alone. */
    public static function value(mixed $value, ?int $typeCode): mixed
    {
        if ($value === null) {
            return null;
        }

        return match ($typeCode) {
            self::SQL_BIGINT => self::decodeBigInt($value),
            self::SQL_BIT => self::decodeBit($value),
            self::SQL_INTEGER, self::SQL_SMALLINT, self::SQL_TINYINT => self::decodeInt($value),
            self::SQL_FLOAT, self::SQL_DOUBLE, self::SQL_REAL, self::SQL_DECIMAL, self::SQL_NUMERIC => self::decodeNumber($value),
            self::SQL_TIMESTAMP, self::SQL_TYPE_TIMESTAMP => self::decodeTemporal($value, false, 'datetime'),
            self::SQL_SS_TIMESTAMP_OFFSET => self::decodeTemporal($value, true, 'datetime'),
            self::SQL_DATE, self::SQL_TYPE_DATE => self::decodeTemporal($value, false, 'date'),
            self::SQL_TIME, self::SQL_TYPE_TIME, self::SQL_SS_TIME2 => self::decodeTemporal($value, false, 'time'),
            self::SQL_GUID => is_string($value) ? strtoupper($value) : self::decodeGeneric($value),
            self::SQL_BINARY, self::SQL_VARBINARY, self::SQL_LONGVARBINARY, self::SQL_SS_UDT => is_string($value) ? TypeConverter::nodeBuffer($value) : self::decodeGeneric($value),
            self::SQL_SS_VARIANT => is_string($value) && preg_match(self::DECIMAL_TEXT, $value) ? TypeConverter::jsNumber($value) : self::decodeGeneric($value),
            default => self::decodeGeneric($value),
        };
    }

    /** sql_variant fetched as text, decoded by its SQL_VARIANT_PROPERTY BaseType. */
    public static function variantValue(mixed $value, ?string $baseType): mixed
    {
        if ($value === null) {
            return null;
        }

        return match (strtoupper(trim((string) $baseType))) {
            'BIT' => self::decodeBit($value),
            'INT', 'SMALLINT', 'TINYINT' => self::decodeInt($value),
            'BIGINT' => self::decodeBigInt($value),
            'DECIMAL', 'NUMERIC', 'MONEY', 'SMALLMONEY', 'FLOAT', 'REAL' => self::decodeNumber($value),
            'DATE' => self::decodeTemporal($value, false, 'date'),
            'TIME' => self::decodeTemporal($value, false, 'time'),
            'DATETIME', 'DATETIME2', 'SMALLDATETIME' => self::decodeTemporal($value, false, 'datetime'),
            'DATETIMEOFFSET' => self::decodeTemporal($value, true, 'datetime'),
            'UNIQUEIDENTIFIER' => self::value($value, self::SQL_GUID),
            'BINARY', 'VARBINARY', 'IMAGE' => self::value($value, self::SQL_BINARY),
            '' => self::value($value, self::SQL_SS_VARIANT),
            default => self::decodeGeneric($value),
        };
    }

    /**
     * Shape a result like node-mssql's recordset. Duplicate names keep the
     * first position and the last column's dataTypeID, and their values
     * collect into a list. An empty column name is kept.
     *
     * @param  array<int, array<string, mixed>>  $columns
     * @param  array<int, array<int, mixed>>  $rawRows
     */
    public static function assembleRows(array $columns, array $rawRows, bool $variantsDecoded = false): array
    {
        $fields = [];
        $seen = [];
        foreach ($columns as $col) {
            $name = (string) ($col['name'] ?? '');
            $typeName = self::fieldTypeName((string) ($col['driverType'] ?? ''), (int) ($col['precision'] ?? 0), (int) ($col['scale'] ?? 0), (bool) ($col['hasPrec'] ?? false));
            $id = self::catalogTypeToOid($typeName);
            if (isset($seen[$name])) {
                $fields[$seen[$name]]['dataTypeID'] = $id;

                continue;
            }
            $seen[$name] = count($fields);
            $fields[] = ['name' => $name, 'dataTypeID' => $id];
        }

        $plan = [];
        foreach ($columns as $i => $col) {
            $code = self::decodeCode((string) ($col['driverType'] ?? ''));
            if ($variantsDecoded && $code === self::SQL_SS_VARIANT) {
                $code = null;
            }
            $plan[$i] = [(string) ($col['name'] ?? ''), $code];
        }

        $rows = [];
        foreach ($rawRows as $raw) {
            $out = [];
            foreach ($plan as $i => [$name, $code]) {
                $decoded = self::value($raw[$i] ?? null, $code);
                if (! array_key_exists($name, $out)) {
                    $out[$name] = $decoded;
                } elseif (is_array($out[$name]) && array_is_list($out[$name])) {
                    $out[$name][] = $decoded;
                } else {
                    $out[$name] = [$out[$name], $decoded];
                }
            }
            $rows[] = $out;
        }

        return ['fields' => $fields, 'rows' => $rows];
    }

    private static function decodeBigInt(mixed $value): mixed
    {
        return is_int($value) ? (string) $value : self::decodeGeneric($value);
    }

    private static function decodeBit(mixed $value): mixed
    {
        return match (true) {
            is_bool($value) => $value,
            is_int($value) => $value !== 0,
            $value === '0', $value === "\0", is_string($value) && strcasecmp($value, 'false') === 0 => false,
            $value === '1', $value === "\x01", is_string($value) && strcasecmp($value, 'true') === 0 => true,
            default => self::decodeGeneric($value),
        };
    }

    private static function decodeInt(mixed $value): mixed
    {
        if (is_string($value) && $value !== '' && ctype_digit($value[0] === '-' ? substr($value, 1) : $value)) {
            return (int) $value;
        }

        return self::decodeGeneric($value);
    }

    private static function decodeNumber(mixed $value): mixed
    {
        return is_float($value) || is_string($value) ? TypeConverter::jsNumber($value) : self::decodeGeneric($value);
    }

    /** Date/time text → `YYYY-MM-DDTHH:MM:SS.mmmZ` (tedious useUTC). $toUtc applies a trailing offset. */
    private static function decodeTemporal(mixed $value, bool $toUtc, string $kind): mixed
    {
        if (! is_string($value)) {
            return self::decodeGeneric($value);
        }
        if ($kind === 'time' && preg_match(Temporal::TIME_TEXT, trim($value), $m)) {
            return sprintf('1970-01-01T%s:%s:%s.%sZ', $m[1], $m[2], $m[3], Temporal::millis($m[4] ?? ''));
        }
        $iso = $toUtc ? Temporal::jsIso($value) : Temporal::zonedToJsIso($value, Temporal::utc());
        if ($iso === null) {
            return $value;
        }

        return match ($kind) {
            'date' => substr($iso, 0, 10) . 'T00:00:00.000Z',
            'time' => '1970-01-01' . substr($iso, 10),
            default => $iso,
        };
    }

    private static function decodeGeneric(mixed $value): mixed
    {
        return is_float($value) ? TypeConverter::jsNumber($value) : $value;
    }

    /** @return array{0: string, 1: int, 2: string, 3: bool, 4: bool} host, port, database, encrypt, trust */
    private static function connectionParts(array $config): array
    {
        $server = (string) ($config['server'] ?? $config['host'] ?? '') ?: 'localhost';
        $host = str_contains($server, ':') ? '[' . $server . ']' : $server;
        $port = (int) ($config['port'] ?? self::DEFAULT_PORT) ?: self::DEFAULT_PORT;

        return [$host, $port, (string) ($config['database'] ?? ''), self::configFlag($config, 'encrypt'), self::configFlag($config, 'trustServerCertificate')];
    }

    private static function configFlag(array $config, string $key): bool
    {
        return (bool) ($config[$key] ?? $config['options'][$key] ?? true);
    }

    // ------------------------------------------------------------------ odbc

    private function queryOdbc(string $query): array
    {
        // odbc_result warns "driver cannot determine length" for xml and that
        // warning would be printed ahead of the JSON body. Swallow it; the
        // rewrite below reads those columns another way.
        set_error_handler(static fn(): bool => true);
        try {
            return $this->queryOdbcUnwarned($query);
        } finally {
            restore_error_handler();
        }
    }

    private function queryOdbcUnwarned(string $query): array
    {
        $result = $this->executeOdbc($query);
        try {
            odbc_binmode($result, ODBC_BINMODE_RETURN);
            odbc_longreadlen($result, self::ODBC_LONG_READ_LEN);
            $count = odbc_num_fields($result);
            if ($count === 0) {
                return ['fields' => [], 'rows' => []];
            }
            $columns = [];
            for ($i = 1; $i <= $count; $i++) {
                $columns[] = self::columnFromOdbcField((string) odbc_field_name($result, $i), (string) odbc_field_type($result, $i), (int) odbc_field_precision($result, $i), (int) odbc_field_scale($result, $i));
            }

            $slots = null;
            $plan = self::odbcFetchPlan($columns);
            if ($plan !== null) {
                $rewritten = $this->tryExecute(self::odbcWrappedSql($query, $plan['parts'], false))
                    ?? $this->tryExecute(self::odbcWrappedSql($query, $plan['parts'], true));
                if ($rewritten instanceof Result) {
                    odbc_free_result($result);
                    $result = $rewritten;
                    odbc_binmode($result, ODBC_BINMODE_RETURN);
                    odbc_longreadlen($result, self::ODBC_LONG_READ_LEN);
                    $slots = $plan['slots'];
                }
            }

            $rawRows = [];
            while (odbc_fetch_row($result)) {
                if ($slots === null) {
                    $raw = [];
                    for ($i = 1; $i <= $count; $i++) {
                        $cell = odbc_result($result, $i);
                        $raw[] = $cell === false ? null : $cell;
                    }
                    $rawRows[] = $raw;

                    continue;
                }
                $raw = array_fill(0, count($columns), null);
                foreach ($slots as $slot) {
                    $cell = odbc_result($result, $slot['src']);
                    $cell = $cell === false ? null : $cell;
                    if ($slot['base'] !== null && $cell !== null) {
                        $base = odbc_result($result, $slot['base']);
                        $cell = self::variantValue($cell, is_string($base) ? trim($base) : null);
                    }
                    $raw[$slot['column']] = $cell;
                }
                $rawRows[] = $raw;
            }

            return self::assembleRows($columns, $rawRows, $slots !== null);
        } finally {
            odbc_free_result($result);
        }
    }

    private function executeOdbc(string $query): Result
    {
        $statement = @odbc_prepare($this->odbc, $query);
        if ($statement === false) {
            $statement = @odbc_exec($this->odbc, $query);
            if ($statement === false) {
                throw new QueryException($this->odbcFailureMessage(), fields: ['code' => odbc_error($this->odbc)]);
            }

            return $statement;
        }
        @odbc_setoption($statement, 2, 0, self::QUERY_TIMEOUT_SECONDS);
        if (@odbc_execute($statement) === false) {
            odbc_free_result($statement);
            throw new QueryException($this->odbcFailureMessage(), fields: ['code' => odbc_error($this->odbc)]);
        }

        return $statement;
    }

    private function tryExecute(string $query): ?Result
    {
        try {
            return $this->executeOdbc($query);
        } catch (QueryException $e) {
            if (str_contains($e->getMessage(), 'Timeout:')) {
                throw $e;
            }

            return null;
        }
    }

    private function odbcFailureMessage(): string
    {
        $message = odbc_errormsg($this->odbc);
        if ($message === '') {
            return 'query failed';
        }
        if (stripos($message, 'timeout') !== false) {
            return 'Timeout: Request failed to complete in ' . (self::QUERY_TIMEOUT_SECONDS * 1000) . 'ms';
        }

        return $message;
    }

    /**
     * xml, CLR UDTs, and sql_variant are bound as SQL_C_CHAR, so the driver
     * reports SQL_NO_TOTAL for xml and empty bytes for UDTs; sql_variant comes
     * back as text, so its base type has to be read beside the value. Build a
     * wrapping SELECT that CASTs those columns. Null when nothing needs it or
     * when column names are empty/duplicated (the wrapper could not alias them).
     *
     * @param  array<int, array<string, mixed>>  $columns
     * @return array{parts: array<int, string>, slots: array<int, array{column: int, src: int, base: int|null}>}|null
     */
    public static function odbcFetchPlan(array $columns): ?array
    {
        $names = array_map(static fn(array $c): string => (string) ($c['name'] ?? ''), $columns);
        if (in_array('', $names, true) || count(array_unique($names)) !== count($names)) {
            return null;
        }
        $kinds = array_map(static fn(array $c): ?string => self::odbcRewriteKind((string) ($c['driverType'] ?? '')), $columns);
        if (array_filter($kinds) === []) {
            return null;
        }

        $parts = [];
        $slots = [];
        $src = 1;
        foreach ($names as $i => $name) {
            $quoted = '[' . str_replace(']', ']]', $name) . ']';
            $base = null;
            if ($kinds[$i] === 'variant') {
                $parts[] = "CAST(SQL_VARIANT_PROPERTY($quoted, 'BaseType') AS nvarchar(128)) AS [__quill_base_$i]";
                $base = $src++;
            }
            $parts[] = match ($kinds[$i]) {
                'xml' => "CAST($quoted AS nvarchar(max)) AS $quoted",
                'udt' => "CAST($quoted AS varbinary(max)) AS $quoted",
                default => $quoted,
            };
            $slots[] = ['column' => $i, 'src' => $src++, 'base' => $base];
        }

        return ['parts' => $parts, 'slots' => $slots];
    }

    /** @param  array<int, string>  $parts */
    public static function odbcWrappedSql(string $query, array $parts, bool $offset): string
    {
        $inner = rtrim(trim($query), " \t\n\r;") . ($offset ? ' OFFSET 0 ROWS' : '');

        return 'SELECT ' . implode(', ', $parts) . ' FROM (' . $inner . ') AS __quill_src';
    }

    public static function odbcRewriteKind(string $typeName): ?string
    {
        return match (strtoupper(preg_replace('/^SQL_/i', '', $typeName) ?? $typeName)) {
            'XML' => 'xml',
            'GEOGRAPHY', 'GEOMETRY', 'HIERARCHYID', 'UDT' => 'udt',
            'SQL_VARIANT', 'VARIANT' => 'variant',
            default => null,
        };
    }

    /**
     * @param  array<int, array{column: int, src: int, base: int|null}>  $slots
     * @param  array<int, array<int, mixed>>  $fetchedRows
     * @return array<int, array<int, mixed>>
     */
    public static function applyFetchSlots(int $columnCount, array $slots, array $fetchedRows): array
    {
        $rawRows = [];
        foreach ($fetchedRows as $fetched) {
            $raw = array_fill(0, $columnCount, null);
            foreach ($slots as $slot) {
                $cell = $fetched[$slot['src'] - 1] ?? null;
                if ($slot['base'] !== null && $cell !== null) {
                    $base = $fetched[$slot['base'] - 1] ?? null;
                    $cell = self::variantValue($cell, is_string($base) ? trim($base) : null);
                }
                $raw[$slot['column']] = $cell;
            }
            $rawRows[] = $raw;
        }

        return $rawRows;
    }

    /** @param  array<int, array<string, mixed>>  $columns */
    private static function hasVariantColumn(array $columns): bool
    {
        return array_any($columns, static fn(array $c): bool => self::odbcRewriteKind((string) ($c['driverType'] ?? '')) === 'variant');
    }

    private function tryQueryPdo(string $query): ?PDOStatement
    {
        try {
            $stmt = $this->connection?->query($query);

            return $stmt instanceof PDOStatement ? $stmt : null;
        } catch (PDOException $e) {
            $state = (string) ($e->errorInfo[0] ?? $e->getCode());
            if (preg_match('/^(08|HYT|S1T)/', $state) === 1) {
                throw $e;
            }

            return null;
        }
    }
}
