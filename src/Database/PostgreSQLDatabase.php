<?php

declare(strict_types=1);

namespace Quill\Database;

use PDO;
use Pdo\Pgsql;
use Quill\Helpers\TextHelper;
use Quill\Helpers\TypeConverter;
use stdClass;

/**
 * PostgreSQL via pdo_pgsql, shaped like node-postgres after JSON.stringify.
 *
 * pdo_pgsql returns bool/int/float natively, bytea as a stream, and
 * everything else (numeric, dates, arrays, json, interval) as text.
 */
class PostgreSQLDatabase extends AbstractDatabase
{
    /** libpq options accepted as connection-string query params (e.g. ?sslmode=require). */
    protected const array DSN_OPTIONS = [
        'sslmode', 'sslcert', 'sslkey', 'sslrootcert', 'sslcrl', 'sslsni', 'sslcompression',
        'application_name', 'fallback_application_name', 'connect_timeout', 'options',
        'client_encoding', 'target_session_attrs', 'channel_binding', 'gssencmode',
        'keepalives', 'keepalives_idle', 'keepalives_interval', 'keepalives_count',
    ];

    /**
     * postgres-interval 1.2 (the parser node-postgres loads). Not end-anchored.
     * Groups: 2 years, 4 months, 6 days, 8 sign, 9 hours, 10 minutes, 11 seconds, 12 fraction.
     */
    private const string INTERVAL_RE = '~(([+-]?\d+)\s+years?)?\s*(([+-]?\d+)\s+mons?)?\s*(([+-]?\d+)\s+days?)?\s*(([+-])?(\d*):(\d\d):(\d\d)\.?(\d{1,6})?)?~';

    /** Array OIDs node-postgres parses: bool[], int2[], int4[], int8[], float4[], float8[], text[], varchar[]. */
    private const array ARRAY_OIDS = [1000, 1005, 1007, 1016, 1021, 1022, 1009, 1015];

    protected ?PDO $connection = null;

    public static function buildDsn(array $config): string
    {
        $dsn = sprintf('pgsql:host=%s;port=%s;dbname=%s', $config['host'], $config['port'] ?? '5432', $config['database']);
        foreach ((array) ($config['options'] ?? []) as $key => $value) {
            if (in_array($key, static::DSN_OPTIONS, true) && is_scalar($value)) {
                $dsn .= ';' . $key . '=' . $value;
            }
        }

        return $dsn;
    }

    public function connect(array $config): void
    {
        $this->connection = new PDO(static::buildDsn($config), $config['user'], $config['password'], [
            PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION,
            PDO::ATTR_DEFAULT_FETCH_MODE => PDO::FETCH_ASSOC,
            PDO::ATTR_EMULATE_PREPARES => false,
            // query() sends the SQL text. A transaction-mode pooler (PgBouncer, Supabase :6543)
            // drops a named prepare before EXECUTE, so skip server-side prepares.
            Pgsql::ATTR_DISABLE_PREPARES => true,
        ]);
    }

    public function disconnect(): void
    {
        $this->connection = null;
    }

    public function query(string $query): array
    {
        $stmt = $this->connection->query($query);
        if ($stmt === false) {
            return ['fields' => [], 'rows' => []];
        }

        $fields = [];
        $natives = [];
        for ($i = 0; $i < $stmt->columnCount(); $i++) {
            $meta = $stmt->getColumnMeta($i);
            $native = (string) ($meta['native_type'] ?? '');
            $natives[] = $native;
            $fields[] = [
                'name' => $meta['name'],
                'dataTypeID' => isset($meta['pgsql:oid']) ? (int) $meta['pgsql:oid'] : static::oidForNativeType($native),
            ];
        }

        $kinds = [];
        foreach ($fields as $i => $field) {
            $kinds[$field['name']] = static::kindFor($field['dataTypeID'], $natives[$i]);
        }

        $rows = $stmt->fetchAll();
        foreach ($rows as &$row) {
            foreach ($kinds as $name => [$kind, $oid]) {
                if (array_key_exists($name, $row)) {
                    $row[$name] = static::decodeKind($row[$name], $kind, $oid);
                }
            }
        }
        unset($row);

        return ['fields' => $fields, 'rows' => $rows];
    }

    public static function schemasSql(): string
    {
        return "SELECT schema_name FROM information_schema.schemata 
                WHERE schema_name NOT LIKE 'pg_%' AND schema_name != 'information_schema'";
    }

    public static function tablesSql(string $schema): string
    {
        return "SELECT table_name, table_schema 
                    FROM information_schema.tables 
                    WHERE table_schema = '{$schema}'
                    
                    UNION
                    
                    SELECT c.relname as table_name, n.nspname as table_schema
                    FROM pg_class c
                    JOIN pg_namespace n ON c.relnamespace = n.oid
                    WHERE n.nspname = '{$schema}' 
                    AND c.relkind = 'm'";
    }

    public static function columnsSql(string $schemaName, string $tableName): string
    {
        return "
    SELECT a.attname AS column_name 
    FROM pg_attribute a 
    JOIN pg_class c ON a.attrelid = c.oid 
    JOIN pg_namespace n ON c.relnamespace = n.oid 
    WHERE n.nspname = '{$schemaName}'
    AND c.relname = '{$tableName}'
    AND c.relkind IN ('r', 'm') 
    AND a.attnum > 0 
    AND NOT a.attisdropped";
    }

    public static function foreignKeysSql(string $schemaName, string $tableName, string $primaryKey): string
    {
        $depluralizedTableName = TextHelper::depluralize($tableName);
        $capitalizedPrimaryKey = TextHelper::capitalize($primaryKey);

        return "SELECT column_name FROM information_schema.columns \n"
            . "  WHERE table_schema = '{$schemaName}' \n"
            . "  and table_name != '{$tableName}' \n"
            . "  and (column_name = '{$primaryKey}' \n"
            . "    or column_name = '{$depluralizedTableName}_{$primaryKey}' \n"
            . "    or column_name = '{$depluralizedTableName}{$capitalizedPrimaryKey}')";
    }

    /** One backslash in the LIKE pattern, which is what the JS string literal sends (`\_` = literal underscore). */
    public static function foreignKeysFallbackSql(string $schemaName, string $tableName, string $primaryKey): string
    {
        $capitalizedPrimaryKey = TextHelper::capitalize($primaryKey);

        return "SELECT column_name FROM information_schema.columns \n"
            . "      WHERE table_schema = '{$schemaName}' \n"
            . "      and table_name != '{$tableName}' \n"
            . "      and (column_name like '{$tableName}%' \n"
            . "      or column_name like '%\\_id' \n"
            . "      or column_name like '%Id' \n"
            . "      or column_name like '%\\_{$primaryKey}' \n"
            . "      or column_name like '%{$capitalizedPrimaryKey}')";
    }

    public static function columnInfoSql(string $schemaName, string $tableName): string
    {
        return "
        SELECT column_name as \"columnName\", udt_name as \"fieldType\", ordinal_position as \"sortNumber\"
        FROM information_schema.columns
        WHERE table_schema = '{$schemaName}' 
          AND table_name = '{$tableName}'
        
        UNION

        SELECT a.attname as \"columnName\", t.typname as \"fieldType\", a.attnum as \"sortNumber\"
        FROM pg_attribute a
        JOIN pg_class c ON a.attrelid = c.oid
        JOIN pg_namespace n ON c.relnamespace = n.oid
        JOIN pg_type t ON a.atttypid = t.oid
        WHERE n.nspname = '{$schemaName}'
          AND c.relname = '{$tableName}'
          AND c.relkind = 'm'
          AND a.attnum > 0
          AND NOT a.attisdropped
        ORDER BY \"sortNumber\"
      ";
    }

    /** OID from typname. Unknown names become varchar 1043, matching node `if (!pgType)`. */
    public static function catalogTypeToOid(string $dataType): int
    {
        return TypeConverter::postgresTypeNameToOID($dataType) ?: 1043;
    }

    /** Fallback when pdo_pgsql omits `pgsql:oid` from column metadata. */
    protected static function oidForNativeType(string $nativeType): int
    {
        return TypeConverter::postgresTypeNameToOID($nativeType);
    }

    protected static function isBinaryType(int $oid, string $nativeType): bool
    {
        return $oid === 17;
    }

    /** One pdo_pgsql cell rewritten to the shape node-postgres would JSON-encode. */
    public static function decodeValue(mixed $value, int $oid, string $nativeType = ''): mixed
    {
        [$kind, $oid] = static::kindFor($oid, $nativeType);

        return static::decodeKind($value, $kind, $oid);
    }

    /**
     * How cells of a column decode, decided once per column rather than once per cell.
     *
     * @return array{0: string, 1: int} [kind, oid]
     */
    protected static function kindFor(int $oid, string $nativeType): array
    {
        $kind = match (true) {
            static::isBinaryType($oid, $nativeType) => 'binary',
            $oid === 114 || $oid === 3802 => 'json',
            in_array($oid, self::ARRAY_OIDS, true) => 'array',
            $oid === 16 => 'bool',
            in_array($oid, [21, 23, 26], true) => 'int',
            $oid === 700 || $oid === 701 => 'float',
            $oid === 20 => 'int8',
            $oid === 1186 => 'interval',
            default => 'text',
        };

        return [$kind, $oid];
    }

    protected static function decodeKind(mixed $value, string $kind, int $oid): mixed
    {
        if ($value === null) {
            return null;
        }
        if ($kind === 'binary') {
            // pdo_pgsql streams bytea already unescaped; only text still carries `\x` or octal escapes.
            return TypeConverter::nodeBuffer(is_resource($value) ? (stream_get_contents($value) ?: '') : self::parseBytea((string) $value));
        }
        if (is_resource($value)) {
            $value = stream_get_contents($value) ?: '';
        }
        if (is_float($value)) {
            return TypeConverter::jsNumber($value);
        }
        if (! is_string($value)) {
            return self::nodePostgresValue($value, $oid);
        }

        if ($kind === 'json') {
            $ok = false;
            $decoded = TypeConverter::tryDecodeJson($value, $ok);

            return $ok ? $decoded : $value;
        }

        return match ($kind) {
            'text' => $value,
            'array' => self::parsePostgresArray($value, $oid),
            'bool' => in_array($value, ['TRUE', 't', 'true', 'y', 'yes', 'on', '1'], true),
            'int' => filter_var($value, FILTER_VALIDATE_INT, FILTER_NULL_ON_FAILURE) ?? $value,
            'float' => is_numeric($value) ? TypeConverter::jsNumber($value) : $value,
            default => self::nodePostgresValue($value, $oid),
        };
    }

    /** int8 is a decimal string in node-postgres; interval is a postgres-interval object. */
    public static function nodePostgresValue(mixed $value, int $oid): mixed
    {
        return match (true) {
            $oid === 20 && is_int($value) => (string) $value,
            $oid === 1186 && is_string($value) => self::parsePostgresInterval($value),
            default => $value,
        };
    }

    /** @return mixed the original literal when the text is not an array */
    public static function parsePostgresArray(string $literal, int $arrayOid): mixed
    {
        $s = trim($literal);
        $eq = strpos($s, '=');
        $brace = strpos($s, '{');
        if ($eq !== false && str_starts_with($s, '[') && $brace !== false && $eq < $brace) {
            $s = substr($s, $eq + 1);
        }
        if (! str_starts_with($s, '{')) {
            return $literal;
        }
        $pos = 0;
        [$value, $ok] = self::parsePostgresArrayAt($s, $pos, $arrayOid);

        return $ok ? $value : $literal;
    }

    public static function parsePostgresInterval(string $raw): stdClass
    {
        $parsed = new stdClass();
        if ($raw === '' || preg_match(self::INTERVAL_RE, $raw, $m) !== 1) {
            return $parsed;
        }
        $negative = ($m[8] ?? '') === '-';
        foreach (['years' => [2, false], 'months' => [4, false], 'days' => [6, false], 'hours' => [9, true], 'minutes' => [10, true], 'seconds' => [11, true]] as $prop => [$group, $signed]) {
            $text = $m[$group] ?? '';
            if ($text === '' || preg_match('/^[+-]?\d+$/', $text) !== 1 || (int) $text === 0) {
                continue;
            }
            $parsed->{$prop} = $signed && $negative ? -(int) $text : (int) $text;
        }
        $millis = self::intervalFractionMillis($m[12] ?? '');
        if ($millis !== null) {
            $parsed->milliseconds = $negative ? -$millis : $millis;
        }

        return $parsed;
    }

    private static function intervalFractionMillis(string $fraction): int|float|null
    {
        if ($fraction === '') {
            return null;
        }
        $micros = (int) substr($fraction . '000000', 0, 6);
        if ($micros === 0) {
            return null;
        }

        return $micros % 1000 === 0 ? intdiv($micros, 1000) : $micros / 1000;
    }

    /** @return array{0: mixed, 1: bool} */
    private static function parsePostgresArrayAt(string $s, int &$pos, int $arrayOid): array
    {
        $len = strlen($s);
        if ($pos >= $len || $s[$pos] !== '{') {
            return [null, false];
        }
        $pos++;
        $out = [];
        while ($pos < $len) {
            $ch = $s[$pos];
            if ($ch === '}') {
                $pos++;

                return [$out, true];
            }
            if ($ch === ',') {
                $pos++;

                continue;
            }
            if ($ch === '{') {
                [$nested, $ok] = self::parsePostgresArrayAt($s, $pos, $arrayOid);
                if (! $ok) {
                    return [null, false];
                }
                $out[] = $nested;

                continue;
            }
            if ($ch === '"') {
                $pos++;
                $buf = '';
                while ($pos < $len && $s[$pos] !== '"') {
                    if ($s[$pos] === '\\' && $pos + 1 < $len) {
                        $pos++;
                    }
                    $buf .= $s[$pos++];
                }
                $pos++;
                $out[] = self::convertPostgresArrayElement($buf, $arrayOid);

                continue;
            }
            $start = $pos;
            while ($pos < $len && $s[$pos] !== ',' && $s[$pos] !== '}') {
                $pos++;
            }
            $token = substr($s, $start, $pos - $start);
            $out[] = $token === 'NULL' ? null : self::convertPostgresArrayElement($token, $arrayOid);
        }

        return [null, false];
    }

    private static function convertPostgresArrayElement(string $token, int $arrayOid): mixed
    {
        return match ($arrayOid) {
            1005, 1007 => filter_var($token, FILTER_VALIDATE_INT, FILTER_NULL_ON_FAILURE) ?? $token,
            1021, 1022 => is_numeric($token) ? TypeConverter::jsNumber($token) : $token,
            1000 => $token === 't' || $token === 'true',
            default => $token,
        };
    }

    /** bytea text: `\x` hex, or the legacy octal-escape format. */
    private static function parseBytea(string $value): string
    {
        if (strncasecmp($value, '\\x', 2) === 0) {
            $decoded = @hex2bin(substr($value, 2));

            return $decoded === false ? $value : $decoded;
        }
        if (! str_contains($value, '\\')) {
            return $value;
        }

        return preg_replace_callback(
            '/\\\\([0-7]{3}|.)/s',
            static fn(array $m): string => strlen($m[1]) === 3 ? chr((int) octdec($m[1])) : $m[1],
            $value,
        );
    }
}
