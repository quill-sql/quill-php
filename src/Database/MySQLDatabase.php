<?php

declare(strict_types=1);

namespace Quill\Database;

use DateTimeZone;
use mysqli;
use Quill\Exception\ConfigurationException;
use Quill\Exception\ConnectionException;
use Quill\Exception\QueryException;
use Quill\Helpers\Temporal;
use Quill\Helpers\TextHelper;
use Quill\Helpers\TypeConverter;

/**
 * MySQL via mysqli, shaped like Node mysql2 after JSON.parse(JSON.stringify(row)).
 *
 * mysqli's text protocol hands every cell back as a string (or null), so the
 * decoders below only ever see strings. Query-field OIDs use the protocol type
 * code; catalog column info uses the information_schema DATA_TYPE text map.
 */
class MySQLDatabase extends AbstractDatabase
{
    public const int MYSQL_CONNECTION_LIMIT = 24;
    public const int MYSQL_DEFAULT_PORT = 3306;
    public const int MYSQL_DEFAULT_OID = 1043;
    public const int MYSQL_BINARY_CHARSET = 63;

    public const int MYSQL_TYPE_DECIMAL = 0;
    public const int MYSQL_TYPE_TINY = 1;
    public const int MYSQL_TYPE_SHORT = 2;
    public const int MYSQL_TYPE_LONG = 3;
    public const int MYSQL_TYPE_FLOAT = 4;
    public const int MYSQL_TYPE_DOUBLE = 5;
    public const int MYSQL_TYPE_NULL = 6;
    public const int MYSQL_TYPE_TIMESTAMP = 7;
    public const int MYSQL_TYPE_LONGLONG = 8;
    public const int MYSQL_TYPE_INT24 = 9;
    public const int MYSQL_TYPE_DATE = 10;
    public const int MYSQL_TYPE_TIME = 11;
    public const int MYSQL_TYPE_DATETIME = 12;
    public const int MYSQL_TYPE_YEAR = 13;
    public const int MYSQL_TYPE_VARCHAR = 15;
    public const int MYSQL_TYPE_BIT = 16;
    public const int MYSQL_TYPE_JSON = 245;
    public const int MYSQL_TYPE_NEWDECIMAL = 246;
    public const int MYSQL_TYPE_ENUM = 247;
    public const int MYSQL_TYPE_SET = 248;
    public const int MYSQL_TYPE_TINY_BLOB = 249;
    public const int MYSQL_TYPE_MEDIUM_BLOB = 250;
    public const int MYSQL_TYPE_LONG_BLOB = 251;
    public const int MYSQL_TYPE_BLOB = 252;
    public const int MYSQL_TYPE_VAR_STRING = 253;
    public const int MYSQL_TYPE_STRING = 254;
    public const int MYSQL_TYPE_GEOMETRY = 255;

    /**
     * Node's mysqlDataTypeIdToPostgresType. The comments in that switch do not
     * match real protocol codes (245 is JSON and 246 is NEWDECIMAL; both land
     * on bytea 17). Kept verbatim for parity.
     */
    private const array DATA_TYPE_ID_MAP = [
        0 => 23, 1 => 23, 2 => 23, 3 => 23, 8 => 23, 9 => 23, 13 => 23,
        4 => 701, 5 => 701,
        7 => 1114, 12 => 1114,
        10 => 1082, 242 => 1082,
        15 => 1043, 25 => 1043, 250 => 1043, 254 => 1043, 255 => 1043,
        16 => 17, 245 => 17, 246 => 17, 247 => 17, 248 => 17, 251 => 17,
    ];

    /** Node's catalogTypeToOid (information_schema DATA_TYPE). */
    private const array TEXT_DATA_TYPE_MAP = [
        'bigint' => 20, 'tinyint' => 21, 'smallint' => 21, 'int' => 23, 'year' => 23,
        'float' => 701, 'double' => 701,
        'varchar' => 1043, 'char' => 1042, 'text' => 25,
        'timestamp' => 1114, 'datetime' => 1114, 'date' => 1082, 'time' => 1083,
        'binary' => 17, 'blob' => 17,
        'json' => 114,
    ];

    protected const string SCHEMA_KEY = 'SCHEMA_NAME';

    protected const string TABLE_KEY = 'TABLE_NAME';

    protected const string TABLE_SCHEMA_KEY = 'TABLE_SCHEMA';

    protected const string COLUMN_KEY = 'COLUMN_NAME';

    protected const string INFO_TYPE_KEY = 'dataType';

    private ?mysqli $connection = null;

    /**
     * `mysql://user:password@host:3306/database`. Percent-decoded like Node's url.parse.
     */
    public static function formatConfig(string $connectionString): array
    {
        $url = parse_url($connectionString);
        if ($url === false) {
            throw new ConfigurationException('Invalid MySQL connection string');
        }

        $query = [];
        if (! empty($url['query'])) {
            parse_str($url['query'], $query);
        }

        $config = [
            'host' => rawurldecode($url['host'] ?? ''),
            'user' => rawurldecode($url['user'] ?? ''),
            'password' => rawurldecode($url['pass'] ?? ''),
            'database' => rawurldecode(ltrim($url['path'] ?? '', '/')),
            'port' => (int) ($url['port'] ?? self::MYSQL_DEFAULT_PORT),
            'ssl' => self::mysqlSsl(isset($query['sslmode']) ? (string) $query['sslmode'] : ''),
        ];
        // Absent means persistent. `?persistent=false` is the connection-string opt-out.
        if (array_key_exists('persistent', $query)) {
            $config['persistent'] = filter_var($query['persistent'], FILTER_VALIDATE_BOOLEAN);
        }

        return $config;
    }

    /**
     * Node's mysqlSsl. mysqli does not read sslmode.
     *
     * @return array<string, bool>|false
     */
    public static function mysqlSsl(string $sslmode): array|false
    {
        if ($sslmode === '' || $sslmode === 'no-verify') {
            return ['rejectUnauthorized' => false];
        }
        if ($sslmode === 'disable') {
            return false;
        }

        return [];
    }

    /** Pool settings Node passes to mysql2. Host keeps the persistent `p:` prefix by default; pass `persistent => false` to opt out. */
    public static function connectConfig(array $config): array
    {
        $persistent = $config['persistent'] ?? true;
        $host = (string) ($config['host'] ?? '');
        if ($persistent && !str_starts_with($host, 'p:')) {
            $host = 'p:' . $host;
        }
        return [
            'host' => $host,
            'user' => $config['user'] ?? '',
            'password' => $config['password'] ?? '',
            'database' => $config['database'] ?? '',
            'port' => (int) ($config['port'] ?? self::MYSQL_DEFAULT_PORT),
            'connectionLimit' => self::MYSQL_CONNECTION_LIMIT,
        ];
    }

    public function connect(array $config): void
    {
        mysqli_report(MYSQLI_REPORT_ERROR | MYSQLI_REPORT_STRICT);
        $o = self::connectConfig($config);
        $ssl = $config['ssl'] ?? ['rejectUnauthorized' => false];
        if ($ssl === false) {
            $this->connection = new mysqli($o['host'], $o['user'], $o['password'], $o['database'], $o['port']);

            return;
        }

        $mysqli = mysqli_init();
        if ($mysqli === false) {
            throw new ConnectionException('MySQL connection is not open');
        }
        $mysqli->ssl_set(null, null, null, null, null);
        $flags = MYSQLI_CLIENT_SSL;
        $skipVerify = is_array($ssl)
            && array_key_exists('rejectUnauthorized', $ssl)
            && $ssl['rejectUnauthorized'] === false;
        if ($skipVerify) {
            $flags |= MYSQLI_CLIENT_SSL_DONT_VERIFY_SERVER_CERT;
        }
        $mysqli->real_connect(
            $o['host'],
            $o['user'],
            $o['password'],
            $o['database'],
            $o['port'],
            null,
            $flags,
        );
        $this->connection = $mysqli;
    }

    public function disconnect(): void
    {
        $this->connection?->close();
        $this->connection = null;
    }

    public function query(string $query): array
    {
        if (! $this->connection instanceof mysqli) {
            throw new ConnectionException('MySQL connection is not open');
        }

        $result = $this->connection->query($query);
        if ($result === false) {
            throw new QueryException($this->connection->error ?: 'MySQL query failed', fields: ['errno' => $this->connection->errno, 'sqlState' => $this->connection->sqlstate]);
        }
        if ($result === true) {
            return ['fields' => [], 'rows' => []];
        }

        try {
            $columns = $result->fetch_fields();
            $fields = [];
            foreach ($columns as $column) {
                $fields[] = ['name' => $column->name, 'dataTypeID' => self::mysqlFieldOIDFromTypeCode((int) $column->type)];
            }

            $plan = [];
            foreach ($columns as $column) {
                $plan[$column->name] = [(int) $column->type, (int) $column->charsetnr];
            }
            $zone = Temporal::localZone();

            $rows = [];
            while ($row = $result->fetch_assoc()) {
                $out = [];
                foreach ($plan as $name => [$type, $charset]) {
                    $out[$name] = self::mysql2Value($row[$name] ?? null, $type, $charset, $zone);
                }
                $rows[] = $out;
            }

            return ['fields' => $fields, 'rows' => $rows];
        } finally {
            $result->free();
        }
    }

    public static function mysqlDataTypeIDToPostgresType(int $typeCode): int
    {
        return self::DATA_TYPE_ID_MAP[$typeCode] ?? self::MYSQL_DEFAULT_OID;
    }

    /**
     * Node's `field.type || 1043`: DECIMAL's protocol code is 0, which is falsy
     * in JavaScript, so it reports 1043 even though the map sends 0 to 23.
     */
    public static function mysqlFieldOIDFromTypeCode(int $typeCode): int
    {
        return $typeCode === 0 ? self::MYSQL_DEFAULT_OID : self::mysqlDataTypeIDToPostgresType($typeCode);
    }

    public static function catalogTypeToOid(string $dataType): int
    {
        return self::TEXT_DATA_TYPE_MAP[strtolower($dataType)] ?? self::MYSQL_DEFAULT_OID;
    }

    /**
     * One mysqli text-protocol cell the way mysql2 + JSON.stringify would render it.
     * Charset 63 is the binary charset (a Node Buffer). $zone is the process zone for
     * DATE/DATETIME/TIMESTAMP text; pass it when decoding many cells.
     */
    public static function mysql2Value(?string $value, int $typeCode, int $charset = 0, ?DateTimeZone $zone = null): mixed
    {
        if ($value === null) {
            return null;
        }
        $zone ??= Temporal::localZone();

        return match ($typeCode) {
            self::MYSQL_TYPE_TINY, self::MYSQL_TYPE_SHORT, self::MYSQL_TYPE_LONG,
            self::MYSQL_TYPE_LONGLONG, self::MYSQL_TYPE_INT24, self::MYSQL_TYPE_YEAR => self::decodeInt($value),
            self::MYSQL_TYPE_FLOAT, self::MYSQL_TYPE_DOUBLE => is_numeric($value) ? TypeConverter::jsNumber($value) : $value,
            self::MYSQL_TYPE_DECIMAL, self::MYSQL_TYPE_NEWDECIMAL, self::MYSQL_TYPE_TIME => $value,
            self::MYSQL_TYPE_DATE, self::MYSQL_TYPE_TIMESTAMP, self::MYSQL_TYPE_DATETIME => Temporal::zonedToJsIso($value, $zone),
            self::MYSQL_TYPE_JSON => self::decodeJson($value),
            self::MYSQL_TYPE_BIT => TypeConverter::nodeBuffer($value),
            self::MYSQL_TYPE_NULL => null,
            default => $charset === self::MYSQL_BINARY_CHARSET ? TypeConverter::nodeBuffer($value) : self::decodeText($value),
        };
    }

    public static function schemasSql(): string
    {
        return <<<'SQL'
SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA
    WHERE schema_name != 'information_schema' 
    AND schema_name != 'performance_schema'
    and schema_name != 'sys';
SQL;
    }

    public static function tablesSql(string $schema): string
    {
        return "SELECT TABLE_NAME, TABLE_SCHEMA FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = '{$schema}'";
    }

    public static function columnsSql(string $schemaName, string $tableName): string
    {
        return "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = '{$schemaName}' AND TABLE_NAME = '{$tableName}'";
    }

    public static function foreignKeysSql(string $schemaName, string $tableName, string $primaryKey): string
    {
        $singular = TextHelper::depluralize($tableName);
        $capitalized = TextHelper::capitalize($primaryKey);

        return <<<SQL
SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS 
    WHERE TABLE_SCHEMA = '{$schemaName}' 
    and table_name != '{$tableName}' 
    and (column_name = '{$primaryKey}' 
    or column_name = '{$singular}\\_{$primaryKey}' 
    or column_name = '{$singular}{$capitalized}' )
SQL;
    }

    public static function foreignKeysFallbackSql(string $schemaName, string $tableName, string $primaryKey): string
    {
        $singular = TextHelper::depluralize($tableName);
        $capitalized = TextHelper::capitalize($primaryKey);

        return <<<SQL
SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS 
        WHERE TABLE_SCHEMA = '{$schemaName}' 
        and table_name != '{$tableName}' 
        and (column_name like '{$singular}%' 
        or column_name like '%\\_id' 
        or column_name like '%Id'
        or column_name like '%\\_{$primaryKey}' 
        or column_name like '%{$capitalized}')
SQL;
    }

    public static function columnInfoSql(string $schemaName, string $tableName): string
    {
        return <<<SQL

      SELECT COLUMN_NAME as columnName, 
      DATA_TYPE as dataType FROM INFORMATION_SCHEMA.COLUMNS 
      WHERE TABLE_SCHEMA = '{$schemaName}' 
      AND TABLE_NAME = '{$tableName}'
    
SQL;
    }

    /** Node's mysql adapter includes an (always empty) catalogName on each table. */
    protected static function tableEntry(array $row, string $schema): array
    {
        return parent::tableEntry($row, $schema) + ['catalogName' => ''];
    }

    /** Integer text within PHP's int range becomes an int; anything else (e.g. unsigned bigint > MaxInt64) stays text. */
    private static function decodeInt(string $value): int|string
    {
        $int = filter_var($value, FILTER_VALIDATE_INT);

        return $int === false ? $value : $int;
    }

    private static function decodeJson(string $value): mixed
    {
        $ok = false;
        $decoded = TypeConverter::tryDecodeJson($value, $ok);

        return $ok ? $decoded : $value;
    }

    /** Text that is not valid UTF-8 is a Node Buffer. */
    private static function decodeText(string $value): array|string
    {
        return preg_match('//u', $value) === 1 ? $value : TypeConverter::nodeBuffer($value);
    }
}
