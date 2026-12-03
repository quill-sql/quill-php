<?php

declare(strict_types=1);

namespace Quill\Database;

use JsonException;
use Quill\Exception\ClickHouseException;
use Quill\Exception\ConfigurationException;
use Quill\Exception\ConnectionException;
use Quill\Exception\HttpException;
use Quill\Exception\QueryException;
use Quill\Helpers\ErrorReporter;
use Quill\Helpers\TextHelper;
use Quill\Helpers\TypeConverter;
use Quill\Http\HttpClient;
use stdClass;
use Throwable;

/**
 * ClickHouse HTTP client. connect() only stores config; the first query()
 * POSTs the statement as FORMAT JSON. meta becomes fields (ClickHouse type
 * to Postgres OID) and data is json_decode'd as the rows.
 */
class ClickHouseDatabase extends AbstractDatabase
{
    // Node's CLICKHOUSE_PG_TYPE_MAP, in declaration order so the first
    // case-insensitive match wins the way Object.keys().find does.
    public const CLICKHOUSE_PG_TYPE_MAP = [
        // Signed Integer Types and Aliases
        'Int8' => 21,
        'TINYINT' => 21,
        'INT1' => 21,
        'BYTE' => 21,
        'TINYINT SIGNED' => 21,
        'INT1 SIGNED' => 21,
        'Int16' => 21,
        'SMALLINT' => 21,
        'SMALLINT SIGNED' => 21,
        'Int32' => 23,
        'INT' => 23,
        'INTEGER' => 23,
        'MEDIUMINT' => 23,
        'MEDIUMINT SIGNED' => 23,
        'INT SIGNED' => 23,
        'INTEGER SIGNED' => 23,
        'Int64' => 20,
        'BIGINT' => 20,
        'SIGNED' => 20,
        'BIGINT SIGNED' => 20,
        'TIME' => 20,
        // Unsigned Integer Types and Aliases
        'UInt8' => 21,
        'TINYINT UNSIGNED' => 21,
        'INT1 UNSIGNED' => 21,
        'UInt16' => 21,
        'SMALLINT UNSIGNED' => 21,
        'UInt32' => 23,
        'MEDIUMINT UNSIGNED' => 23,
        'INT UNSIGNED' => 23,
        'INTEGER UNSIGNED' => 23,
        'UInt64' => 20,
        'UNSIGNED' => 20,
        'BIGINT UNSIGNED' => 20,
        'BIT' => 20,
        'SET' => 20,
        // Floating Point Types and Aliases
        'Float32' => 700,
        'FLOAT' => 700,
        'REAL' => 700,
        'SINGLE' => 700,
        'Float64' => 701,
        'DOUBLE' => 701,
        'DOUBLE PRECISION' => 701,
        'BFloat16' => 700,
        // Decimal Types
        'Decimal' => 1700,
        'Decimal32' => 1700,
        'Decimal64' => 1700,
        'Decimal128' => 1700,
        'Decimal256' => 1700,
        // Boolean Type
        'Bool' => 16,
        // String Types and Aliases
        'String' => 25,
        'LONGTEXT' => 25,
        'MEDIUMTEXT' => 25,
        'TINYTEXT' => 25,
        'TEXT' => 25,
        'LONGBLOB' => 17,
        'MEDIUMBLOB' => 17,
        'TINYBLOB' => 17,
        'BLOB' => 17,
        'VARCHAR' => 1043,
        'CHAR' => 1042,
        'CHAR LARGE OBJECT' => 25,
        'CHAR VARYING' => 1043,
        'CHARACTER LARGE OBJECT' => 25,
        'CHARACTER VARYING' => 1043,
        'NCHAR LARGE OBJECT' => 25,
        'NCHAR VARYING' => 1043,
        'NATIONAL CHARACTER LARGE OBJECT' => 25,
        'NATIONAL CHARACTER VARYING' => 1043,
        'NATIONAL CHAR VARYING' => 1043,
        'NATIONAL CHARACTER' => 1042,
        'NATIONAL CHAR' => 1042,
        'BINARY LARGE OBJECT' => 17,
        'BINARY VARYING' => 17,
        // Fixed String
        'FixedString' => 1042,
        // Identifier Types
        'UUID' => 2950,
        // Date and Time Types
        'Date' => 1082,
        'Date32' => 1082,
        'DateTime' => 1184,
        'DateTime64' => 1184,
        // Array Types
        'Array' => 2277,
        // JSON-like Types
        'JSON' => 3802,
        'Nested' => 3802,
        // Binary Types
        'IPv4' => 17,
        'IPv6' => 17,
        // Enum Types
        'Enum8' => 10045,
        'Enum16' => 10045,
        // Geospatial-like Types
        'Point' => 17,
        'Ring' => 17,
        'Polygon' => 17,
        // Specialized Types
        'Nothing' => 17,
        'Interval' => 1186,
    ];

    private const int DEFAULT_OID = 1043;

    private ?string $baseUrl = null;

    private string $username = 'default';

    private string $password = '';

    private string $database = 'default';

    private bool $closed = false;

    public function connect(array $config): void
    {
        $rawUrl = (string) ($config['url'] ?? '');
        if ($rawUrl === '') {
            $rawUrl = 'http://localhost:8123';
        }
        $this->baseUrl = self::normalizeUrl($rawUrl);
        $username = (string) ($config['username'] ?? '');
        $this->username = $username === '' ? 'default' : $username;
        $this->password = (string) ($config['password'] ?? '');
        $database = (string) ($config['database'] ?? '');
        $this->database = $database === '' ? 'default' : $database;
        $this->closed = false;
    }

    public function disconnect(): void
    {
        $this->closed = true;
    }

    public function isClosed(): bool
    {
        return $this->closed;
    }

    /**
     * Resolved endpoint and credentials used for the next request.
     * database is always present; Go's client defaults it to "default".
     *
     * @return array{url: string, username: string, password: string, database: string}
     */
    public function clientConfig(): array
    {
        return [
            'url' => $this->baseUrl ?? '',
            'username' => $this->username,
            'password' => $this->password,
            'database' => $this->database,
        ];
    }

    public function query(string $query): array
    {
        if ($this->baseUrl === null) {
            throw new ConnectionException('clickhouse client is nil');
        }

        $request = self::buildRequest($this->clientConfig(), $query);
        try {
            $response = HttpClient::request('POST', $request['url'], $request['headers'], $request['body'], timeout: 0);
        } catch (HttpException $e) {
            throw self::parseError($e) ?? $e;
        }
        if (!$response->ok()) {
            throw self::exceptionForStatus($response->status, $response->body);
        }

        return self::shapeResponse($response->body);
    }

    /**
     * http[s]://user:password@host:8123 -> {url, username, password}.
     * Credentials stay as written (not percent-decoded). A missing port is
     * omitted. IPv6 hosts are bracketed. Go's config has no database field,
     * so the URL path is not returned.
     *
     * @return array{url: string, username: string, password: string}
     */
    public static function formatConfig(string $connectionString): array
    {
        $parsed = parse_url($connectionString);
        if ($parsed === false || empty($parsed['scheme']) || !isset($parsed['host']) || $parsed['host'] === '') {
            throw new ConfigurationException('Invalid URL');
        }

        $url = strtolower($parsed['scheme']) . '://' . self::formatHost($parsed['host']);
        if (isset($parsed['port'])) {
            $url .= ':' . $parsed['port'];
        }

        [$username, $password] = self::rawCredentials($connectionString);
        if ($username === '') {
            $username = 'default';
        }

        return [
            'url' => $url,
            'username' => $username,
            'password' => $password,
        ];
    }

    /**
     * Default ports are 8123 (http) and 8443 (https). Non-http(s) schemes
     * are rejected with Node's protocol error.
     */
    public static function normalizeUrl(string $url): string
    {
        if ($url === '') {
            $url = 'http://localhost:8123';
        }
        $parsed = parse_url($url);
        if ($parsed === false || empty($parsed['scheme']) || !isset($parsed['host']) || $parsed['host'] === '') {
            throw new ConfigurationException('Invalid URL');
        }
        $scheme = strtolower($parsed['scheme']);
        if ($scheme !== 'http' && $scheme !== 'https') {
            throw new ConfigurationException(
                'ClickHouse URL protocol must be either http or https. Got: ' . $scheme . ':',
            );
        }
        $port = isset($parsed['port']) ? (string) $parsed['port'] : ($scheme === 'https' ? '8443' : '8123');

        return $scheme . '://' . self::formatHost($parsed['host']) . ':' . $port;
    }

    /** Parameterised type prefixes → CLICKHOUSE_PG_TYPE_MAP key. Nullable/LowCardinality wrappers are unwrapped first. */
    private const array PREFIX_TYPES = [
        'Map(' => 'JSON', 'AggregateFunction(' => 'JSON', 'SimpleAggregateFunction(' => 'JSON',
        'Array(' => 'Array', 'Tuple(' => 'Array',
        'Enum8(' => 'Enum8', 'Enum16(' => 'Enum16',
        'Decimal(' => 'Decimal', 'Decimal32(' => 'Decimal', 'Decimal64(' => 'Decimal', 'Decimal128(' => 'Decimal', 'Decimal256(' => 'Decimal',
        'DateTime(' => 'DateTime', 'DateTime64(' => 'DateTime64',
        'FixedString(' => 'FixedString',
    ];

    public static function parseType(string $type): int
    {
        $normalized = preg_replace('/\s+/', ' ', trim($type)) ?? trim($type);
        foreach (['Nullable(', 'LowCardinality('] as $wrapper) {
            if (str_starts_with($normalized, $wrapper)) {
                return self::parseType(self::unwrap($normalized, $wrapper));
            }
        }
        foreach (self::PREFIX_TYPES as $prefix => $name) {
            if (str_starts_with($normalized, $prefix)) {
                return self::CLICKHOUSE_PG_TYPE_MAP[$name];
            }
        }
        $oid = self::lookupOid($normalized);
        if ($oid !== null) {
            return $oid;
        }
        ErrorReporter::background('clickhouse', 'type', 'Unknown ClickHouse type: ' . $type . '. Defaulting to VARCHAR.');

        return self::DEFAULT_OID;
    }

    /**
     * @clickhouse/client parseError. Returns a ClickHouseException whose
     * message is the DB::Exception text, or the original error when the
     * body is not a ClickHouse exception.
     *
     * @param Throwable|string|null $error
     */
    public static function parseError($error): Throwable|ClickHouseException|null
    {
        if ($error === null) {
            return null;
        }
        $text = $error instanceof Throwable ? $error->getMessage() : (string) $error;
        $extracted = self::extractClickHouseError($text);
        if (!$extracted instanceof ClickHouseException) {
            return $error instanceof Throwable ? $error : new QueryException($text);
        }
        if ($error instanceof Throwable) {
            return new ClickHouseException(
                $extracted->getMessage(),
                $extracted->clickHouseCode,
                $extracted->clickHouseType,
                $error,
            );
        }

        return $extracted;
    }

    public static function exceptionForStatus(int $status, string $body): Throwable
    {
        $msg = trim($body) === '' ? (string) $status : $body;
        $parsed = self::parseError(new QueryException($msg));
        if ($parsed instanceof Throwable) {
            return $parsed;
        }

        return new QueryException($msg);
    }

    /**
     * Strip one trailing semicolon, then append FORMAT JSON.
     */
    public static function formatQuery(string $sql): string
    {
        $query = trim($sql);
        if (str_ends_with($query, ';')) {
            $query = trim(substr($query, 0, -1));
        }

        return $query . ' FORMAT JSON';
    }

    /**
     * POST body, URL, and auth headers for one statement.
     * HTTP uses Authorization: Basic. HTTPS uses X-ClickHouse-User / X-ClickHouse-Key.
     * Content-Type is text/plain so ClickHouse reads the body as SQL.
     * No session_id is sent. database is a query parameter (default "default").
     *
     * @param array{url?: string, username?: string, password?: string, database?: string} $config
     * @return array{method: string, url: string, headers: array<string, string>, body: string}
     */
    public static function buildRequest(array $config, string $sql): array
    {
        $baseUrl = (string) ($config['url'] ?? 'http://localhost:8123');
        $username = (string) ($config['username'] ?? '');
        if ($username === '') {
            $username = 'default';
        }
        $password = (string) ($config['password'] ?? '');
        $database = (string) ($config['database'] ?? '');
        if ($database === '') {
            $database = 'default';
        }

        $parts = parse_url($baseUrl);
        $scheme = strtolower($parts['scheme'] ?? 'http');
        $query = http_build_query(['database' => $database], '', '&', PHP_QUERY_RFC3986);
        $url = $baseUrl . (str_contains($baseUrl, '?') ? '&' : '?') . $query;

        // libcurl labels a string POST body as application/x-www-form-urlencoded.
        // ClickHouse then parses the SQL as form parameters, so force text/plain.
        $headers = [
            'Content-Type' => 'text/plain; charset=utf-8',
        ];
        if ($scheme === 'https') {
            $headers['X-ClickHouse-User'] = $username;
            $headers['X-ClickHouse-Key'] = $password;
        } else {
            $headers['Authorization'] = 'Basic ' . base64_encode($username . ':' . $password);
        }

        return [
            'method' => 'POST',
            'url' => $url,
            'headers' => $headers,
            'body' => self::formatQuery($sql),
        ];
    }

    /**
     * @return array{fields: array<int, array{name: mixed, dataTypeID: int}>, rows: mixed}
     */
    public static function shapeResponse(string $body): array
    {
        if (trim($body) === '') {
            return [
                'fields' => [],
                'rows' => [],
            ];
        }

        try {
            $decoded = json_decode($body, false, 512, JSON_THROW_ON_ERROR);
        } catch (JsonException $e) {
            $parsed = self::parseError($e);
            throw $parsed instanceof Throwable ? $parsed : $e;
        }

        if (!$decoded instanceof stdClass) {
            throw new QueryException('ClickHouse response was not a JSON object');
        }

        $fields = [];
        if (isset($decoded->meta) && is_array($decoded->meta)) {
            foreach ($decoded->meta as $field) {
                $name = $field->name ?? null;
                $type = $field->type ?? '';
                $fields[] = [
                    'name' => $name,
                    'dataTypeID' => self::parseType((string) $type),
                ];
            }
        }

        $rows = isset($decoded->data) ? TypeConverter::jsonValue($decoded->data) : [];

        return [
            'fields' => $fields,
            'rows' => $rows,
        ];
    }

    public static function schemasSql(): string
    {
        return "SELECT DISTINCT database AS schema_name \n"
            . "                 FROM system.tables \n"
            . "                 WHERE LOWER(database) NOT IN ('system', 'information_schema')";
    }

    public static function tablesSql(string $schema): string
    {
        return "SELECT name as table_name, database as table_schema \n"
            . "                         FROM system.tables \n"
            . "                         WHERE database = '" . $schema . "'";
    }

    public static function columnsSql(string $schemaName, string $tableName): string
    {
        return "SELECT name as column_name \n"
            . "                 FROM system.columns \n"
            . "                 WHERE database = '" . $schemaName . "' AND table = '" . $tableName . "'";
    }

    public static function columnInfoSql(string $schemaName, string $tableName): string
    {
        return "\n"
            . "                SELECT \n"
            . "                    name as \"columnName\", \n"
            . "                    type as \"fieldType\"\n"
            . "                FROM system.columns\n"
            . "                WHERE database = '" . $schemaName . "' \n"
            . "                AND table = '" . $tableName . "'\n"
            . '            ';
    }

    public static function foreignKeysSql(string $schemaName, string $tableName, string $primaryKey): string
    {
        $depluralized = TextHelper::depluralize($tableName);
        $capitalized = TextHelper::capitalize($primaryKey);

        return "SELECT column_name FROM information_schema.columns \n"
            . "  WHERE table_schema = '" . $schemaName . "' \n"
            . "  and table_name != '" . $tableName . "' \n"
            . "  and (column_name = '" . $primaryKey . "' \n"
            . "    or column_name = '" . $depluralized . '_' . $primaryKey . "' \n"
            . "    or column_name = '" . $depluralized . $capitalized . "')";
    }

    public static function foreignKeysFallbackSql(string $schemaName, string $tableName, string $primaryKey): string
    {
        $capitalized = TextHelper::capitalize($primaryKey);

        return "SELECT column_name FROM information_schema.columns \n"
            . "      WHERE table_schema = '" . $schemaName . "' \n"
            . "      and table_name != '" . $tableName . "' \n"
            . "      and (column_name like '" . $tableName . "%' \n"
            . "      or column_name like '%\\_id' \n"
            . "      or column_name like '%Id' \n"
            . "      or column_name like '%\\_" . $primaryKey . "' \n"
            . "      or column_name like '%" . $capitalized . "')";
    }

    public static function catalogTypeToOid(string $dataType): int
    {
        return self::parseType($dataType);
    }

    private static function formatHost(string $host): string
    {
        $host = strtolower($host);
        if (str_starts_with($host, '[') && str_ends_with($host, ']')) {
            $host = substr($host, 1, -1);
        }
        if (str_contains($host, ':')) {
            return '[' . $host . ']';
        }

        return $host;
    }

    /**
     * Userinfo as written. parse_url can disagree with Node's URL.username
     * on percent-encoding, so the authority is sliced the way Go does.
     *
     * @return array{0: string, 1: string}
     */
    private static function rawCredentials(string $connectionString): array
    {
        $rest = $connectionString;
        $schemePos = strpos($rest, '://');
        if ($schemePos !== false) {
            $rest = substr($rest, $schemePos + 3);
        }
        $end = strlen($rest);
        $cut = strcspn($rest, '/?#');
        if ($cut < $end) {
            $end = $cut;
        }
        $authority = substr($rest, 0, $end);
        $at = strrpos($authority, '@');
        if ($at === false) {
            return ['', ''];
        }
        $userinfo = substr($authority, 0, $at);
        $colon = strpos($userinfo, ':');
        if ($colon === false) {
            return [$userinfo, ''];
        }

        return [substr($userinfo, 0, $colon), substr($userinfo, $colon + 1)];
    }

    private static function unwrap(string $normalized, string $prefix): string
    {
        if (strlen($normalized) <= strlen($prefix)) {
            return '';
        }

        return substr($normalized, strlen($prefix), -1);
    }

    /** Case-insensitive CLICKHOUSE_PG_TYPE_MAP lookup; the first declared spelling wins, like Object.keys().find. */
    private static function lookupOid(string $normalized): ?int
    {
        static $lower = null;
        $lower ??= array_reduce(
            array_keys(self::CLICKHOUSE_PG_TYPE_MAP),
            static fn(array $acc, string $name): array => $acc + [strtolower($name) => self::CLICKHOUSE_PG_TYPE_MAP[$name]],
            [],
        );

        return $lower[strtolower($normalized)] ?? null;
    }

    private static function remainderHasThreeUpper(string $s): bool
    {
        $len = strlen($s);
        for ($i = 1; $i + 3 <= $len; $i++) {
            if (
                $s[$i] >= 'A' && $s[$i] <= 'Z'
                && $s[$i + 1] >= 'A' && $s[$i + 1] <= 'Z'
                && $s[$i + 2] >= 'A' && $s[$i + 2] <= 'Z'
            ) {
                return true;
            }
        }

        return false;
    }

    private static function extractClickHouseError(string $text): ?ClickHouseException
    {
        if (!preg_match('/(Code|Error): (\d+)/s', $text, $codeMatch, PREG_OFFSET_CAPTURE)) {
            return null;
        }
        $code = $codeMatch[2][0];
        $rest = substr($text, $codeMatch[0][1] + strlen($codeMatch[0][0]));

        $excMarks = [];
        $offset = 0;
        while (true) {
            $idx = strpos($rest, 'Exception: ', $offset);
            if ($idx === false) {
                break;
            }
            $mark = $idx + strlen('Exception: ');
            $excMarks[] = $mark;
            $offset = $mark;
        }

        for ($i = count($excMarks) - 1; $i >= 0; $i--) {
            $after = substr($rest, $excMarks[$i]);
            if (!preg_match_all('/\(([A-Z0-9_]+)\)/', $after, $typeMatches, PREG_OFFSET_CAPTURE)) {
                continue;
            }
            $parenStart = null;
            $type = null;
            $count = count($typeMatches[1]);
            for ($j = 0; $j < $count; $j++) {
                $typeStart = $typeMatches[1][$j][1];
                if (self::remainderHasThreeUpper(substr($after, $typeStart))) {
                    $parenStart = $typeMatches[0][$j][1];
                    $type = $typeMatches[1][$j][0];
                }
            }
            if ($parenStart === null || $type === null) {
                continue;
            }

            return new ClickHouseException(substr($after, 0, $parenStart), $code, $type);
        }

        return null;
    }
}
