<?php

declare(strict_types=1);

namespace Quill\Database;

use Exception;
use Quill\Exception\ConfigurationException;
use Quill\Exception\ConnectionException;
use Quill\Exception\HttpException;
use Quill\Exception\QueryException;
use Quill\Helpers\ErrorReporter;
use Quill\Helpers\Temporal;
use Quill\Helpers\TextHelper;
use Quill\Helpers\TypeConverter;
use Quill\Http\HttpClient;
use Quill\Http\HttpResponse;
use Throwable;

/**
 * Snowflake over the password session REST API (no PECL, no Composer driver).
 *
 * connect() only stores the Node formatSnowflakeConfig fields. The first
 * query() POSTs /session/v1/login-request, then /queries/v1/query-request.
 * Row cells are strings in data.rowset; data.rowtype supplies name and type.
 */
class SnowflakeDatabase extends AbstractDatabase
{
    // Node's POSTGRES_SNOWFLAKE_MAP. Catalog lookups index this with
    // INFORMATION_SCHEMA DATA_TYPE as Snowflake returns it (already upper case).
    public const POSTGRES_SNOWFLAKE_MAP = [
        'NUMBER' => 1700,
        'DECIMAL' => 1700,
        'NUMERIC' => 1700,
        'FIXED' => 1700,
        'INT' => 23,
        'INTEGER' => 23,
        'BIGINT' => 20,
        'SMALLINT' => 21,
        'TINYINT' => 21,
        'BYTEINT' => 21,
        'FLOAT' => 701,
        'FLOAT4' => 700,
        'FLOAT8' => 701,
        'DOUBLE' => 701,
        'REAL' => 700,
        'BOOLEAN' => 16,
        'VARCHAR' => 1043,
        'CHAR' => 1042,
        'CHARACTER' => 1042,
        'STRING' => 25,
        'TEXT' => 25,
        'BINARY' => 17,
        'VARBINARY' => 17,
        'DATE' => 1082,
        'DATETIME' => 1184,
        'TIME' => 1083,
        'TIMESTAMP' => 1184,
        'TIMESTAMP_LTZ' => 1184,
        'TIMESTAMP_NTZ' => 1114,
        'TIMESTAMP_TZ' => 1184,
        'VARIANT' => 3802,
        'OBJECT' => 3802,
        'ARRAY' => 2277,
        'GEOGRAPHY' => 25,
        'GEOMETRY' => 25,
        'VECTOR' => 3802,
    ];

    // snowflake-connector FIELD_ID → snowflake-sdk getType() name.
    private const array FIELD_ID_TO_NAME = [
        0 => 'FIXED',
        1 => 'REAL',
        2 => 'TEXT',
        3 => 'DATE',
        4 => 'TIMESTAMP',
        5 => 'VARIANT',
        6 => 'TIMESTAMP_LTZ',
        7 => 'TIMESTAMP_TZ',
        8 => 'TIMESTAMP_NTZ',
        9 => 'OBJECT',
        10 => 'ARRAY',
        11 => 'BINARY',
        12 => 'TIME',
        13 => 'BOOLEAN',
        14 => 'GEOGRAPHY',
        15 => 'GEOMETRY',
        16 => 'VECTOR',
    ];

    private const array JSON_TYPES = [
        'VARIANT' => true,
        'OBJECT' => true,
        'ARRAY' => true,
        'GEOGRAPHY' => true,
        'GEOMETRY' => true,
        'VECTOR' => true,
    ];

    private const array NUMERIC_TYPES = [
        'NUMBER' => true,
        'DECIMAL' => true,
        'NUMERIC' => true,
        'FIXED' => true,
        'INT' => true,
        'INTEGER' => true,
        'BIGINT' => true,
        'SMALLINT' => true,
        'TINYINT' => true,
        'BYTEINT' => true,
        'FLOAT' => true,
        'FLOAT4' => true,
        'FLOAT8' => true,
        'DOUBLE' => true,
        'REAL' => true,
    ];

    private const array TEXT_TYPES = [
        'VARCHAR' => true,
        'CHAR' => true,
        'CHARACTER' => true,
        'STRING' => true,
        'TEXT' => true,
    ];

    protected const string SCHEMA_KEY = 'SCHEMA_NAME';

    protected const string TABLE_KEY = 'tableName';

    protected const string TABLE_SCHEMA_KEY = 'schemaName';

    protected const string COLUMN_KEY = 'COLUMN_NAME';

    protected const string INFO_TYPE_KEY = 'dataType';

    /** @var array<string, mixed>|null */
    private ?array $config = null;

    private ?string $token = null;

    private ?string $host = null;

    private ?string $sessionTimezone = null;

    private int $sequenceId = 0;

    private static ?string $activeTimezone = null;

    // Queries wait 180 seconds. Logout is a small POST at the end of the request,
    // including from __destruct, so a server that accepts and never answers must
    // not hold the worker for the query timeout.
    private const int LOGOUT_TIMEOUT_SECONDS = 5;

    public function connect(array $config): void
    {
        $this->config = $config;
        $this->token = null;
        $this->host = null;
        $this->sessionTimezone = null;
        $this->sequenceId = 0;
    }

    public function disconnect(): void
    {
        if ($this->token !== null && $this->host !== null) {
            try {
                $this->send('POST', '/session/logout-request', [], [
                    'Authorization' => self::authorizationHeader($this->token),
                    'Accept' => 'application/json',
                    'Content-Type' => 'application/json',
                ], self::LOGOUT_TIMEOUT_SECONDS);
            } catch (Throwable $e) {
                ErrorReporter::background('snowflake', 'disconnect', $e);
            }
        }
        $this->token = null;
    }

    public function query(string $query): array
    {
        $this->ensureSession();
        $request = self::queryRequest($query, (string) $this->token, $this->sequenceId);
        $this->sequenceId++;
        $response = $this->send('POST', $request['path'], $request['body'], $request['headers']);
        $response = $this->followResultUrl($response);
        $this->assertOk($response);

        $data = is_array($response['data'] ?? null) ? $response['data'] : [];
        if (isset($data['rowsetBase64']) && !isset($data['rowset']) && !isset($data['rowtype'])) {
            throw new QueryException('Snowflake returned an Arrow result; expected JSON rowset');
        }

        $rowtype = $data['rowtype'] ?? $data['rowType'] ?? [];
        $rowset = $data['rowset'] ?? $data['rowSet'] ?? [];
        if (!is_array($rowtype)) {
            $rowtype = [];
        }
        if (!is_array($rowset)) {
            $rowset = [];
        }
        $chunkHeaders = is_array($data['chunkHeaders'] ?? null) ? $data['chunkHeaders'] : [];
        foreach ($data['chunks'] ?? [] as $chunk) {
            if (!is_array($chunk) || !is_string($chunk['url'] ?? null) || $chunk['url'] === '') {
                continue;
            }
            foreach ($this->downloadChunk($chunk['url'], $chunkHeaders) as $row) {
                $rowset[] = $row;
            }
        }

        $previous = self::$activeTimezone;
        self::$activeTimezone = $this->sessionTimezone;
        try {
            return self::shapeResult($rowtype, $rowset);
        } finally {
            self::$activeTimezone = $previous;
        }
    }

    /**
     * Node formatSnowflakeConfig. account is the URL hostname. database and
     * warehouse are pathname segments 1 and 2. Userinfo is percent-decoded.
     *
     * @return array{account: string, username: string, password: string, database: string, warehouse: string}
     */
    public static function formatConfig(string $connectionString): array
    {
        $parsed = parse_url($connectionString);
        $scheme = is_array($parsed) ? (string) ($parsed['scheme'] ?? '') : '';
        $host = is_array($parsed) ? (string) ($parsed['host'] ?? '') : '';
        if ($scheme === '' || $host === '') {
            throw new ConfigurationException('Invalid URL: ' . $connectionString);
        }
        $parts = explode('/', (string) ($parsed['path'] ?? ''));

        return [
            'account' => $host,
            'username' => rawurldecode((string) ($parsed['user'] ?? '')),
            'password' => rawurldecode((string) ($parsed['pass'] ?? '')),
            'database' => $parts[1] ?? '',
            'warehouse' => $parts[2] ?? '',
        ];
    }

    /**
     * Node snowflake-sdk splits account on the first dot. The locator is
     * ACCOUNT_NAME. The remainder is the region used to build the host.
     * us-west-2 is omitted from the hostname. A host that already contains
     * snowflakecomputing. is used as-is, and its first label is the account.
     *
     * @return array{0: string, 1: string} [host, accountName]
     */
    public static function accountEndpoint(string $account): array
    {
        $account = trim($account);
        $account = preg_replace('#\Ahttps?://#i', '', $account);
        $account = preg_replace('#/.*\z#', '', $account);
        if (stripos($account, 'snowflakecomputing.') !== false) {
            return [$account, explode('.', $account, 2)[0]];
        }

        $parts = explode('.', $account, 2);
        $locator = $parts[0];
        $region = $parts[1] ?? '';
        if ($region === '' || strcasecmp($region, 'us-west-2') === 0) {
            $host = $locator . '.snowflakecomputing.com';
        } elseif (stripos($region, 'cn-') === 0) {
            $host = $locator . '.' . $region . '.snowflakecomputing.cn';
        } else {
            $host = $locator . '.' . $region . '.snowflakecomputing.com';
        }

        return [$host, $locator];
    }

    public static function requestId(): string
    {
        $bytes = random_bytes(16);
        $bytes[6] = chr((ord($bytes[6]) & 0x0f) | 0x40);
        $bytes[8] = chr((ord($bytes[8]) & 0x3f) | 0x80);
        $hex = bin2hex($bytes);

        return sprintf(
            '%s-%s-%s-%s-%s',
            substr($hex, 0, 8),
            substr($hex, 8, 4),
            substr($hex, 12, 4),
            substr($hex, 16, 4),
            substr($hex, 20),
        );
    }

    /**
     * @return array{url: string, body: array<string, mixed>, headers: array<string, string>}
     */
    public static function loginRequest(array $config): array
    {
        $account = (string) ($config['account'] ?? '');
        [$host, $accountName] = self::accountEndpoint($account);
        $login = (string) ($config['username'] ?? '');
        if ($login === '') {
            $login = (string) ($config['user'] ?? '');
        }
        $query = ['requestId' => self::requestId()];
        $warehouse = (string) ($config['warehouse'] ?? '');
        $database = (string) ($config['database'] ?? '');
        if ($warehouse !== '') {
            $query['warehouse'] = $warehouse;
        }
        if ($database !== '') {
            $query['databaseName'] = $database;
        }
        $url = 'https://' . $host . '/session/v1/login-request?' . http_build_query($query);

        return [
            'url' => $url,
            'body' => [
                'data' => [
                    'CLIENT_APP_ID' => 'JavaScript',
                    'CLIENT_APP_VERSION' => '1.6.0',
                    'ACCOUNT_NAME' => $accountName,
                    'LOGIN_NAME' => $login,
                    'PASSWORD' => (string) ($config['password'] ?? ''),
                    'SESSION_PARAMETERS' => [
                        'CLIENT_SESSION_KEEP_ALIVE' => true,
                    ],
                ],
            ],
            'headers' => [
                'Accept' => 'application/json',
                'Content-Type' => 'application/json',
            ],
        ];
    }

    /**
     * @return array{path: string, body: array<string, mixed>, headers: array<string, string>}
     */
    public static function queryRequest(string $sql, string $token, int $sequenceId = 0): array
    {
        return [
            'path' => '/queries/v1/query-request?' . http_build_query(['requestId' => self::requestId()]),
            'body' => [
                'sqlText' => $sql,
                'asyncExec' => false,
                'sequenceId' => $sequenceId,
                'querySubmissionTime' => (int) round(microtime(true) * 1000),
                'disableOfflineChunks' => false,
            ],
            'headers' => [
                'Accept' => 'application/json',
                'Content-Type' => 'application/json',
                'Authorization' => self::authorizationHeader($token),
            ],
        ];
    }

    /**
     * Catalog / raw POSTGRES_SNOWFLAKE_MAP lookup. Upper-cases strings and
     * translates FIELD_ID integers. Unknown types are missing (null), not 0.
     */
    public static function snowflakeDataTypeToPostgresOID($typeName): ?int
    {
        $name = self::normalizeTypeName($typeName);
        if ($name === null) {
            return null;
        }

        return self::POSTGRES_SNOWFLAKE_MAP[$name] ?? null;
    }

    /**
     * OID from snowflake-sdk col.getType() on a query result.
     * GEOGRAPHY and GEOMETRY are reported as object, so they are 3802.
     * The map's GEOGRAPHY: 25 entry is only for INFORMATION_SCHEMA.
     * Unknown types are missing (null). Query fields use 0 for that case.
     */
    public static function queryResultTypeToPostgresOID($typeName): ?int
    {
        $name = self::normalizeTypeName($typeName);
        if ($name === null) {
            return null;
        }
        if ($name === 'GEOGRAPHY' || $name === 'GEOMETRY') {
            $name = 'OBJECT';
        }

        return self::POSTGRES_SNOWFLAKE_MAP[$name] ?? null;
    }

    /**
     * dataTypeID stored on a query field. Unmapped types are 0 (Go's zero int),
     * while queryResultTypeToPostgresOID itself stays null.
     */
    public static function queryResultDataTypeId($typeName): int
    {
        $oid = self::queryResultTypeToPostgresOID($typeName);

        return $oid ?? 0;
    }

    /**
     * One cell the way snowflake-sdk + JSON.stringify would render it.
     * Cells are the JSON rowset form (decimal numbers, epoch days, "1"/"0" booleans, hex binary).
     *
     * @param mixed $value
     * @param mixed $typeName
     */
    public static function normalizeValue($value, $typeName = null): mixed
    {
        return self::normalizeTyped($value, self::normalizeTypeName($typeName));
    }

    /** normalizeValue for a type name that is already upper-cased (once per column, not once per cell). */
    private static function normalizeTyped(mixed $value, ?string $type): mixed
    {
        if ($value === null) {
            return $type === 'TIME' ? 'NULL' : null;
        }
        if ($type !== null && isset(self::JSON_TYPES[$type])) {
            return self::parseJson($value);
        }
        if (($type === 'BINARY' || $type === 'VARBINARY') && is_string($value)) {
            return TypeConverter::nodeBuffer(TypeConverter::hexToBytes($value));
        }
        if ($type !== null && isset(self::NUMERIC_TYPES[$type])) {
            if (is_bool($value)) {
                return $value;
            }

            return TypeConverter::jsNumber($value);
        }
        if ($type !== null && isset(self::TEXT_TYPES[$type]) && is_string($value)) {
            return $value;
        }
        if (is_string($value) && $type !== null) {
            return self::coerceString($value, $type);
        }

        return self::valueByKind($value);
    }

    /**
     * @param array<int, array<string, mixed>> $rowtype
     * @param array<int, mixed> $rowset
     * @return array{fields: array<int, array{name: string, dataTypeID: int}>, rows: array<int, array<string, mixed>>}
     */
    public static function shapeResult(array $rowtype, array $rowset): array
    {
        $fields = [];
        $names = [];
        $types = [];
        foreach ($rowtype as $column) {
            if (!is_array($column)) {
                continue;
            }
            $name = (string) ($column['name'] ?? '');
            $type = $column['type'] ?? null;
            $names[] = $name;
            $types[] = self::normalizeTypeName($type);
            $fields[] = [
                'name' => $name,
                'dataTypeID' => self::queryResultDataTypeId($type),
            ];
        }

        $rows = [];
        foreach ($rowset as $row) {
            if (!is_array($row)) {
                continue;
            }
            $built = [];
            $list = array_is_list($row);
            foreach ($names as $index => $name) {
                if ($list) {
                    $cell = $row[$index] ?? null;
                } else {
                    $cell = $row[$name] ?? null;
                }
                $built[$name] = self::normalizeTyped($cell, $types[$index]);
            }
            $rows[] = $built;
        }

        return [
            'fields' => $fields,
            'rows' => $rows,
        ];
    }

    public static function schemasSql(): string
    {
        return "SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA\n"
            . "    WHERE SCHEMA_NAME != 'INFORMATION_SCHEMA'";
    }

    public static function tablesSql(string $schema): string
    {
        return "SELECT \n"
            . "      TABLE_NAME as \"tableName\",\n"
            . "      TABLE_SCHEMA as \"schemaName\"\n"
            . "      FROM INFORMATION_SCHEMA.TABLES\n"
            . "      WHERE  TABLE_SCHEMA = '" . $schema . "';\n"
            . '    ';
    }

    public static function columnsSql(string $schemaName, string $tableName): string
    {
        return "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = '"
            . $schemaName . "' AND TABLE_NAME = '" . $tableName . "'";
    }

    public static function columnInfoSql(string $schemaName, string $tableName): string
    {
        return "SELECT \n"
            . "      COLUMN_NAME as \"columnName\", DATA_TYPE as \"dataType\"\n"
            . "      FROM INFORMATION_SCHEMA.COLUMNS\n"
            . "      WHERE TABLE_SCHEMA = '" . $schemaName . "' AND TABLE_NAME = '" . $tableName . "';\n"
            . '    ';
    }

    public static function foreignKeysSql(string $schemaName, string $tableName, string $primaryKey): string
    {
        $depluralized = TextHelper::depluralize($tableName);
        $capitalized = TextHelper::capitalize($primaryKey);

        return "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS \n"
            . "    WHERE TABLE_SCHEMA = '" . $schemaName . "' \n"
            . "    AND TABLE_NAME = '" . $schemaName . "' \n"
            . "    and TABLE_NAME != '" . $tableName . "' \n"
            . "    and (COLUMN_NAME = '" . $primaryKey . "' \n"
            . "    or COLUMN_NAME = '" . $depluralized . '_' . $primaryKey . "' \n"
            . "    or COLUMN_NAME = '" . $depluralized . $capitalized . "')";
    }

    public static function foreignKeysFallbackSql(string $schemaName, string $tableName, string $primaryKey): string
    {
        $depluralized = TextHelper::depluralize($tableName);
        $capitalized = TextHelper::capitalize($primaryKey);

        return "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS \n"
            . "      WHERE TABLE_SCHEMA = '" . $schemaName . "' \n"
            . "      AND TABLE_NAME = '" . $schemaName . "' \n"
            . "      and TABLE_NAME != '" . $tableName . "' \n"
            . "      and (COLUMN_NAME like '" . $depluralized . "%' \n"
            . "        or column_name like '%\\_id' \n"
            . "        or column_name like '%Id'\n"
            . "        or COLUMN_NAME like '%\\_" . $primaryKey . "' \n"
            . "        or COLUMN_NAME like '%" . $capitalized . "')";
    }

    /** Column info indexes POSTGRES_SNOWFLAKE_MAP with no case folding; unmapped DATA_TYPE values are 0. */
    public static function catalogTypeToOid(string $dataType): int
    {
        return self::POSTGRES_SNOWFLAKE_MAP[$dataType] ?? 0;
    }

    private function ensureSession(): void
    {
        if ($this->token !== null) {
            return;
        }
        if ($this->config === null) {
            throw new ConnectionException('Snowflake connection is not configured');
        }
        $request = self::loginRequest($this->config);
        $this->host = self::accountEndpoint((string) ($this->config['account'] ?? ''))[0];
        $response = $this->send('POST', $request['url'], $request['body'], $request['headers']);
        $this->assertOk($response);
        $token = is_array($response['data'] ?? null) ? ($response['data']['token'] ?? null) : null;
        if (!is_string($token) || $token === '') {
            throw new ConnectionException('Snowflake login failed: no session token');
        }
        $this->token = $token;
        $parameters = is_array($response['data']['parameters'] ?? null) ? $response['data']['parameters'] : [];
        foreach ($parameters as $parameter) {
            if (!is_array($parameter)) {
                continue;
            }
            if (strcasecmp((string) ($parameter['name'] ?? ''), 'TIMEZONE') === 0) {
                $this->sessionTimezone = (string) ($parameter['value'] ?? '');
            }
        }
    }

    private function followResultUrl(array $response): array
    {
        for ($attempt = 0; $attempt < 30; $attempt++) {
            $data = $response['data'] ?? null;
            if (!is_array($data)) {
                return $response;
            }
            $url = null;
            foreach (['getResultUrl', 'resultUrl', 'url'] as $key) {
                if (is_string($data[$key] ?? null) && $data[$key] !== '') {
                    $url = $data[$key];
                    break;
                }
            }
            if ($url === null) {
                return $response;
            }
            $code = (string) ($response['code'] ?? '');
            $inProgress = in_array($code, ['333334', '333001'], true)
                || (array_key_exists('success', $response) && $response['success'] === false);
            $hasRows = array_key_exists('rowset', $data) || array_key_exists('rowtype', $data);
            if ($hasRows && !$inProgress) {
                return $response;
            }
            if ($attempt > 0) {
                usleep(200000);
            }
            $response = $this->send('GET', $url, null, [
                'Authorization' => self::authorizationHeader((string) $this->token),
                'Accept' => 'application/json',
            ]);
        }

        return $response;
    }

    /**
     * @param array<string, mixed> $chunkHeaders
     * @return array<int, mixed>
     */
    private function downloadChunk(string $url, array $chunkHeaders): array
    {
        $headers = [];
        foreach ($chunkHeaders as $name => $value) {
            if (is_string($name) && (is_string($value) || is_numeric($value))) {
                $headers[$name] = (string) $value;
            }
        }
        if ($this->sameHost($url) || $headers === []) {
            $headers['Authorization'] = self::authorizationHeader((string) $this->token);
            $headers['Accept'] = 'application/json';
        }
        return self::parseChunkBody($this->http('GET', $url, null, $headers)->body);
    }

    /**
     * Rows from a result chunk body. Snowflake's chunk files are JSON
     * fragments: the rows as comma-separated arrays with no enclosing
     * brackets (snowflake-sdk parses them as '[' . body . ']'). A complete
     * JSON document (a row list, or an object carrying a rowset) is also
     * accepted. The body may still be gzipped if curl did not inflate it.
     *
     * @return array<int, mixed>
     */
    public static function parseChunkBody(string $body): array
    {
        if (str_starts_with($body, "\x1f\x8b")) {
            $inflated = gzdecode($body);
            if ($inflated !== false) {
                $body = $inflated;
            }
        }
        if (str_starts_with($body, "\xEF\xBB\xBF")) {
            $body = substr($body, 3);
        }
        $body = trim($body);
        if ($body === '') {
            return [];
        }

        $decoded = json_decode($body, true);
        if (json_last_error() !== JSON_ERROR_NONE) {
            $decoded = json_decode('[' . $body . ']', true);
            if (json_last_error() !== JSON_ERROR_NONE) {
                throw new QueryException('Snowflake result chunk is not valid JSON');
            }
        }
        if (!is_array($decoded)) {
            return [];
        }
        if (array_is_list($decoded)) {
            return $decoded;
        }
        if (isset($decoded['rowset']) && is_array($decoded['rowset'])) {
            return $decoded['rowset'];
        }
        if (isset($decoded['data']['rowset']) && is_array($decoded['data']['rowset'])) {
            return $decoded['data']['rowset'];
        }

        return [];
    }

    /**
     * @param array<string, string> $headers
     */
    private function send(string $method, string $urlOrPath, ?array $body, array $headers, int $timeout = 180): array
    {
        $response = $this->http($method, $urlOrPath, $body, $headers, $timeout);
        $decoded = $response->json();
        if (is_array($decoded) && array_is_list($decoded)) {
            return [
                'success' => true,
                'data' => ['rowset' => $decoded],
            ];
        }
        if (!is_array($decoded)) {
            $snippet = $response->snippet();
            throw new HttpException(
                'Snowflake request failed: invalid JSON (HTTP ' . $response->status . ')'
                . ($snippet !== '' ? ' ' . $snippet : ''),
            );
        }

        return $decoded;
    }

    /**
     * @param array<string, string> $headers
     */
    private function http(string $method, string $urlOrPath, ?array $body, array $headers, int $timeout = 180): HttpResponse
    {
        $url = $this->absoluteUrl($urlOrPath);

        return $body !== null && $method !== 'GET'
            ? HttpClient::json($method, $url, $body, $headers, timeout: $timeout, followRedirects: true)
            : HttpClient::request($method, $url, $headers, timeout: $timeout, followRedirects: true);
    }

    private function absoluteUrl(string $urlOrPath): string
    {
        if (str_starts_with($urlOrPath, 'https://') || str_starts_with($urlOrPath, 'http://')) {
            return $urlOrPath;
        }
        $path = str_starts_with($urlOrPath, '/') ? $urlOrPath : '/' . $urlOrPath;

        return 'https://' . $this->host . $path;
    }

    private function sameHost(string $url): bool
    {
        if (!str_starts_with($url, 'http://') && !str_starts_with($url, 'https://')) {
            return true;
        }
        $host = parse_url($url, PHP_URL_HOST);

        return is_string($host) && strcasecmp($host, (string) $this->host) === 0;
    }

    private static function authorizationHeader(string $token): string
    {
        return 'Snowflake Token="' . $token . '"';
    }

    private function assertOk(array $response): void
    {
        if (!array_key_exists('success', $response) || $response['success'] === true) {
            return;
        }
        $message = $response['message'] ?? null;
        if (!is_string($message) || $message === '') {
            $data = $response['data'] ?? null;
            $message = is_array($data) ? (string) ($data['errorMessage'] ?? '') : '';
        }
        throw new QueryException($message, fields: [
            'code' => $response['code'] ?? null,
            'sqlState' => $response['data']['sqlState'] ?? null,
            'data' => $response['data'] ?? null,
        ]);
    }

    /**
     * @param mixed $typeName
     */
    private static function normalizeTypeName($typeName): ?string
    {
        if ($typeName === null) {
            return null;
        }
        if (is_int($typeName)) {
            return self::FIELD_ID_TO_NAME[$typeName] ?? null;
        }
        if (!is_string($typeName) || $typeName === '') {
            return null;
        }

        return strtoupper($typeName);
    }

    /**
     * @param mixed $value
     * @return mixed
     */
    private static function parseJson($value)
    {
        if (is_array($value) || !is_string($value) || $value === '') {
            return $value;
        }
        $ok = false;
        $decoded = TypeConverter::tryDecodeJson($value, $ok);
        if (!$ok) {
            return $value;
        }

        return $decoded;
    }

    /** JSON rowset text for a typed column: "1"/"0" booleans, epoch days, epoch seconds (+ offset minutes). */
    private static function coerceString(string $value, string $type): mixed
    {
        return match ($type) {
            'BOOLEAN' => match (true) {
                $value === '1', strcasecmp($value, 'TRUE') === 0 => true,
                $value === '0', strcasecmp($value, 'FALSE') === 0 => false,
                default => $value,
            },
            'DATE' => match (true) {
                preg_match('/^\d{4}-\d{2}-\d{2}/', $value) === 1 => substr($value, 0, 10),
                is_numeric($value) => gmdate('Y-m-d', (int) $value * 86400),
                default => $value,
            },
            'TIME' => match (true) {
                preg_match('/^\d{2}:\d{2}:\d{2}/', $value) === 1 => substr($value, 0, 8),
                is_numeric($value) => gmdate('H:i:s', ((int) floor((float) $value) % 86400 + 86400) % 86400),
                default => $value,
            },
            'TIMESTAMP', 'TIMESTAMP_NTZ', 'DATETIME' => self::coerceTimestampString($value, false, false),
            'TIMESTAMP_LTZ' => self::coerceTimestampString($value, true, true),
            'TIMESTAMP_TZ' => self::coerceTimestampString($value, true, false),
            default => $value,
        };
    }

    /**
     * Epoch text `seconds[.fraction][ offsetMinutes+1440]` → `Y-m-d H:i:s.mmm[ ±HHMM]`.
     * Text that is already rendered that way passes through.
     */
    private static function coerceTimestampString(string $value, bool $withOffset, bool $ltz): string
    {
        // The common shape, `seconds.fraction` with no offset, is split by hand; anything else goes through the regexes.
        $dot = strpos($value, '.');
        if ($dot !== false && ! str_contains($value, ' ') && ctype_digit(substr($value, 0, $dot)) && ctype_digit($fraction = substr($value, $dot + 1))) {
            $seconds = (int) substr($value, 0, $dot);
            $ms = Temporal::millis($fraction);
            $offset = null;
        } else {
            if (preg_match('/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3}(?: [+-]\d+)?$/', $value) === 1) {
                return $value;
            }
            if (preg_match('/^(-?\d+)(?:\.(\d+))?(?: (-?\d+))?$/', $value, $m) !== 1) {
                return $value;
            }
            $seconds = (int) $m[1];
            $ms = Temporal::millis($m[2] ?? '');
            $offset = isset($m[3]) ? ((int) $m[3] - 1440) * 60 : null;
        }

        if ($withOffset && $offset === null && $ltz && self::$activeTimezone) {
            try {
                [$clock, $zoneOffset] = Temporal::localClock($seconds, Temporal::zone(self::$activeTimezone));

                return $clock . '.' . $ms . ' ' . Temporal::offsetLabel($zoneOffset);
            } catch (Exception) {
                // unknown session zone: fall through to UTC
            }
        }
        $offset = $withOffset ? ($offset ?? 0) : 0;
        $rendered = gmdate('Y-m-d H:i:s', $seconds + $offset) . '.' . $ms;

        return $withOffset ? $rendered . ' ' . Temporal::offsetLabel($offset) : $rendered;
    }

    private static function valueByKind(mixed $value): mixed
    {
        return is_int($value) || is_float($value) ? TypeConverter::jsNumber($value) : $value;
    }
}
