<?php

declare(strict_types=1);

namespace Quill\Database;

use Quill\Exception\ConfigurationException;
use Quill\Exception\ConnectionException;
use Quill\Exception\HttpException;
use Quill\Exception\QueryException;
use Quill\Helpers\Temporal;
use Quill\Helpers\TypeConverter;
use Quill\Http\HttpClient;

/**
 * Databricks via the SQL Statement Execution REST API.
 *
 * Query columns use the Thrift type-code map (STRING is text 25, FLOAT is float4 700).
 * information_schema data_type strings use the name map (STRING is varchar 1043, FLOAT is float8 701).
 */
class DatabricksDatabase extends AbstractDatabase
{
    private const array COMPLEX_BASES = ['array' => true, 'map' => true, 'struct' => true, 'union' => true, 'variant' => true, 'object' => true];

    /** Coarse decode kind per scalar base type; anything else is text. */
    private const array KINDS = [
        'boolean' => 'boolean',
        'tinyint' => 'number', 'byte' => 'number', 'smallint' => 'number', 'short' => 'number', 'int' => 'number', 'integer' => 'number',
        'bigint' => 'number', 'long' => 'number', 'float' => 'number', 'double' => 'number', 'decimal' => 'number',
        'date' => 'temporal', 'timestamp' => 'temporal', 'timestamp_ntz' => 'temporal',
        'binary' => 'binary',
    ];

    private const int MISSING_TYPE_OID = 3802;
    private const int UNKNOWN_TYPE_OID = 1043;

    // information_schema data_type (upper-cased, parameters stripped).
    private const array DATATYPE_NAME_MAP = [
        'BIGINT' => 20,
        'BINARY' => 17,
        'BOOLEAN' => 16,
        'DATE' => 1082,
        'DECIMAL' => 1700,
        'DOUBLE' => 701,
        'FLOAT' => 701,
        'INT' => 23,
        'INTERVAL' => 1186,
        'VOID' => 2278,
        'SMALLINT' => 21,
        'STRING' => 1043,
        'TIMESTAMP' => 1114,
        'TIMESTAMP_NTZ' => 1114,
        'TINYINT' => 21,
        'ARRAY' => 2277,
        'MAP' => 3802,
        'STRUCT' => 3802,
        'VARIANT' => 3802,
        'OBJECT' => 3802,
    ];

    // Thrift TTypeId. Missing descriptor → 3802. Unknown id → 1043.
    private const array DATATYPE_ID_MAP = [
        0 => 16,
        1 => 21,
        2 => 21,
        3 => 23,
        4 => 20,
        5 => 700,
        6 => 701,
        7 => 25,
        8 => 1114,
        9 => 17,
        10 => 2277,
        11 => 3802,
        12 => 3802,
        13 => 3802,
        14 => 3802,
        15 => 1700,
        16 => 1043,
        17 => 1082,
        18 => 1043,
        19 => 1042,
        20 => 1186,
        21 => 1186,
    ];

    // Lower-cased Thrift names with a trailing _type removed.
    // BYTE, SHORT, and LONG are the Statement Execution API spellings of tinyint, smallint, and bigint.
    private const array DATATYPE_CODE_MAP = [
        'boolean' => 16,
        'tinyint' => 21,
        'byte' => 21,
        'smallint' => 21,
        'short' => 21,
        'int' => 23,
        'bigint' => 20,
        'long' => 20,
        'float' => 700,
        'double' => 701,
        'string' => 25,
        'timestamp' => 1114,
        'timestamp_ntz' => 1114,
        'binary' => 17,
        'array' => 2277,
        'map' => 3802,
        'struct' => 3802,
        'union' => 3802,
        'user_defined' => 3802,
        'decimal' => 1700,
        'null' => 1043,
        'date' => 1082,
        'varchar' => 1043,
        'char' => 1042,
        'interval_year_month' => 1186,
        'interval_day_time' => 1186,
        'interval' => 1186,
    ];

    protected const string TABLE_KEY = 'tableName';

    protected const string TABLE_SCHEMA_KEY = 'schemaName';

    protected const string COLUMN_KEY = 'columnName';

    protected const string INFO_TYPE_KEY = 'dataType';

    private ?array $client = null;

    public static function formatConfig(string $connectionString): array
    {
        $parsed = parse_url($connectionString);
        if ($parsed === false) {
            throw new ConfigurationException('Invalid Databricks connection string');
        }

        // Go's User.Password uses PathUnescape: percent-decode once, leave `+` as `+`.
        $token = $parsed['pass'] ?? '';
        if ($token !== '') {
            $token = rawurldecode($token);
        }

        $config = [
            'host' => $parsed['host'] ?? '',
            'path' => $parsed['path'] ?? '',
            'token' => $token,
        ];

        $catalog = '';
        if (isset($parsed['query'])) {
            $query = [];
            parse_str($parsed['query'], $query);
            if (array_key_exists('catalog', $query)) {
                $catalog = trim((string) $query['catalog']);
            }
        }
        if ($catalog !== '') {
            $config['catalog'] = $catalog;
        }
        return $config;
    }

    /**
     * @param int|string|null $typeCode
     */
    public static function typeCodeToOid($typeCode): int
    {
        if ($typeCode === null) {
            return self::MISSING_TYPE_OID;
        }
        if (is_int($typeCode)) {
            return self::DATATYPE_ID_MAP[$typeCode] ?? self::UNKNOWN_TYPE_OID;
        }
        if (!is_string($typeCode)) {
            return self::UNKNOWN_TYPE_OID;
        }

        $normalized = strtolower(trim($typeCode));
        if ($normalized === '') {
            return self::MISSING_TYPE_OID;
        }
        $paren = strpos($normalized, '(');
        if ($paren !== false) {
            $normalized = substr($normalized, 0, $paren);
        }
        $angle = strpos($normalized, '<');
        if ($angle !== false) {
            $normalized = substr($normalized, 0, $angle);
        }
        if (str_ends_with($normalized, '_type')) {
            $normalized = substr($normalized, 0, -5);
        }
        return self::DATATYPE_CODE_MAP[$normalized] ?? self::UNKNOWN_TYPE_OID;
    }

    public static function catalogTypeToOid(string $dataType): int
    {
        $base = $dataType;
        $angle = strpos($base, '<');
        if ($angle !== false) {
            $base = substr($base, 0, $angle);
        }
        $paren = strpos($base, '(');
        if ($paren !== false) {
            $base = substr($base, 0, $paren);
        }
        $base = strtoupper(trim($base));
        return self::DATATYPE_NAME_MAP[$base] ?? self::UNKNOWN_TYPE_OID;
    }

    /**
     * One cell in the JSON shape the Node Databricks client produces.
     * Dates are UTC ISO strings. Whole floats become ints through TypeConverter::jsNumber.
     * BINARY becomes a Node Buffer. Null stays null.
     *
     * @param mixed $value
     */
    public static function nodeValue($value, string $typeName = ''): mixed
    {
        return self::coerce($value, self::typeInfo($typeName));
    }

    public static function schemasSql(): string
    {
        return 'SELECT schema_name
        FROM system.information_schema.schemata
        WHERE schema_name != "information_schema"';
    }

    public static function tablesSql(string $schema): string
    {
        return "SELECT
                        table_name as tableName,
                        table_schema as schemaName,
                        table_catalog as catalogName
                        FROM system.information_schema.tables
                        WHERE table_schema = '" . $schema . "'";
    }

    public static function columnsSql(string $schemaName, string $tableName): string
    {
        return "SELECT
          column_name as columnName
          FROM system.information_schema.columns
          WHERE table_schema = '" . $schemaName . "'
            AND table_name = '" . $tableName . "'
          ORDER BY ordinal_position";
    }

    public static function columnInfoSql(string $schemaName, string $tableName): string
    {
        return "SELECT
                        column_name as columnName,
                        data_type as dataType
                        FROM system.information_schema.columns
                        WHERE table_schema = '" . $schemaName . "'
                            AND table_name = '" . $tableName . "'
                        ORDER BY ordinal_position";
    }

    protected static function tableEntry(array $row, string $schema): array
    {
        return parent::tableEntry($row, $schema) + ['catalogName' => self::text($row['catalogName'] ?? null)];
    }

    public static function statementBody(string $sql, array $client): array
    {
        $body = [
            'warehouse_id' => $client['warehouse_id'] ?? '',
            'statement' => $sql,
            'wait_timeout' => '50s',
            'disposition' => 'INLINE',
            'format' => 'JSON_ARRAY',
        ];
        $catalog = isset($client['catalog']) ? trim((string) $client['catalog']) : '';
        if ($catalog !== '') {
            $body['catalog'] = $catalog;
        }
        return $body;
    }

    /**
     * manifest.schema.columns[].type_name selects the query OID.
     * type_text, when present, tells the normalizer about parameters and nested BINARY fields.
     * data_array cells are strings or null.
     */
    public static function rowsFromStatement(array $result): array
    {
        $columns = $result['manifest']['schema']['columns'] ?? [];
        if (!is_array($columns)) {
            $columns = [];
        }

        $fields = [];
        $names = [];
        $types = [];
        foreach ($columns as $column) {
            if (!is_array($column)) {
                continue;
            }
            $typeName = $column['type_name'] ?? null;
            $typeText = $column['type_text'] ?? null;
            if (!is_string($typeText) || $typeText === '') {
                $typeText = is_string($typeName) ? $typeName : '';
            }
            $fields[] = [
                'name' => $column['name'] ?? '',
                'dataTypeID' => self::typeCodeToOid($typeName),
            ];
            $names[] = $column['name'] ?? '';
            $types[] = self::typeInfo($typeText);
        }

        $dataArray = $result['result']['data_array'] ?? [];
        if (!is_array($dataArray)) {
            $dataArray = [];
        }

        $rows = [];
        foreach ($dataArray as $rowArray) {
            if (!is_array($rowArray)) {
                $rowArray = [];
            }
            $row = [];
            foreach ($types as $index => $info) {
                $row[$names[$index]] = self::coerce($rowArray[$index] ?? null, $info);
            }
            $rows[] = $row;
        }

        return [
            'fields' => $fields,
            'rows' => $rows,
        ];
    }

    public function connect(array $config): void
    {
        $path = (string) ($config['path'] ?? '');
        $catalog = trim((string) ($config['catalog'] ?? ''));
        $client = [
            'host' => (string) ($config['host'] ?? ''),
            'path' => $path,
            'token' => (string) ($config['token'] ?? ''),
            'warehouse_id' => $this->warehouseId($path),
        ];
        if ($catalog !== '') {
            $client['catalog'] = $catalog;
        }
        $this->client = $client;
    }

    /** Resolved host/token/warehouse (and catalog when set) used for the next request. */
    public function clientConfig(): array
    {
        return $this->requireClient();
    }

    public function disconnect(): void
    {
        $this->client = null;
    }

    public function query(string $query): array
    {
        $client = $this->requireClient();
        $response = $this->request('POST', '/api/2.0/sql/statements', self::statementBody($query, $client));
        $response = $this->waitForStatement($response);
        $response = $this->collectChunks($response);
        return self::rowsFromStatement($response);
    }

    private function warehouseId(string $path): string
    {
        $parts = explode('/', $path);
        for ($i = count($parts) - 1; $i >= 0; $i--) {
            if ($parts[$i] !== '') {
                return $parts[$i];
            }
        }
        return '';
    }

    private function requireClient(): array
    {
        if ($this->client === null) {
            throw new ConnectionException('Databricks client is not connected');
        }
        return $this->client;
    }

    private function waitForStatement(array $response): array
    {
        $attempts = 0;
        while ($this->isInProgress($response)) {
            $attempts++;
            if ($attempts > 300) {
                throw new QueryException('Databricks statement did not finish');
            }
            $id = $response['statement_id'] ?? '';
            if (!is_string($id) || $id === '') {
                throw new QueryException('Databricks statement is pending without a statement_id');
            }
            usleep(200000);
            $response = $this->request('GET', '/api/2.0/sql/statements/' . rawurlencode($id));
        }

        $state = strtoupper((string) ($response['status']['state'] ?? ''));
        if ($state !== 'SUCCEEDED') {
            $message = $response['status']['error']['message'] ?? ($state !== '' ? $state : 'UNKNOWN');
            throw new QueryException((string) $message, fields: [
                'errorCode' => $response['status']['error']['error_code'] ?? null,
                'sqlState' => $response['status']['sql_state'] ?? null,
            ]);
        }
        return $response;
    }

    private function isInProgress(array $response): bool
    {
        $state = strtoupper((string) ($response['status']['state'] ?? ''));
        return $state === 'PENDING' || $state === 'RUNNING';
    }

    private function collectChunks(array $response): array
    {
        $rows = $response['result']['data_array'] ?? [];
        if (!is_array($rows)) {
            $rows = [];
        }
        $id = $response['statement_id'] ?? '';
        $next = $response['result']['next_chunk_index'] ?? null;
        $guard = 0;
        while ($next !== null && is_string($id) && $id !== '') {
            $guard++;
            if ($guard > 10000) {
                throw new QueryException('Databricks result chunk loop did not finish');
            }
            $chunk = $this->request(
                'GET',
                '/api/2.0/sql/statements/' . rawurlencode($id) . '/result/chunks/' . rawurlencode((string) $next),
            );
            if (!isset($chunk['data_array']) && !empty($chunk['external_links'])) {
                throw new QueryException('Databricks returned external result links; INLINE results were requested');
            }
            foreach ($chunk['data_array'] ?? [] as $row) {
                $rows[] = $row;
            }
            $next = $chunk['next_chunk_index'] ?? null;
        }
        if (!isset($response['result']) || !is_array($response['result'])) {
            $response['result'] = [];
        }
        $response['result']['data_array'] = $rows;
        return $response;
    }

    private function request(string $method, string $path, ?array $body = null): array
    {
        $client = $this->requireClient();
        if ($client['host'] === '') {
            throw new ConnectionException('Databricks host is missing');
        }
        $url = 'https://' . $client['host'] . $path;
        $headers = ['Authorization' => 'Bearer ' . $client['token'], 'Accept' => 'application/json'];
        $response = $body === null
            ? HttpClient::request($method, $url, $headers)
            : HttpClient::json($method, $url, $body, $headers);

        $decoded = $response->json();
        if (!is_array($decoded)) {
            throw new HttpException('Databricks returned a non-JSON response (HTTP ' . $response->status . ')');
        }
        if (!$response->ok()) {
            $message = $decoded['message'] ?? ($decoded['status']['error']['message'] ?? ('HTTP ' . $response->status));
            throw new QueryException((string) $message, fields: ['errorCode' => $decoded['error_code'] ?? null]);
        }
        return $decoded;
    }

    private static function typeInfo(string $typeName): array
    {
        $stripped = trim($typeName);
        if ($stripped === '') {
            return ['base' => '', 'kind' => 'text'];
        }
        if (preg_match('/^([A-Za-z0-9_]+)\s*(.*)$/s', $stripped, $match) !== 1) {
            return ['base' => strtolower($stripped), 'kind' => 'text'];
        }
        $base = strtolower($match[1]);
        if (str_ends_with($base, '_type')) {
            $base = substr($base, 0, -5);
        }
        $info = ['base' => $base, 'kind' => self::KINDS[$base] ?? (isset(self::COMPLEX_BASES[$base]) ? 'complex' : 'text')];
        $rest = $match[2];
        if ($rest !== '' && $rest[0] === '<' && str_ends_with($rest, '>')) {
            $args = self::splitTypeArgs(substr($rest, 1, -1));
            if ($base === 'array') {
                $info['element'] = self::typeInfo($args[0] ?? '');
            } elseif ($base === 'map') {
                $info['value'] = self::typeInfo($args[1] ?? ($args[0] ?? ''));
            } elseif ($base === 'struct') {
                $info['fields'] = self::structFields($args);
            }
        }
        return $info;
    }

    private static function splitTypeArgs(string $inner): array
    {
        $args = [];
        $depth = 0;
        $current = '';
        $length = strlen($inner);
        for ($i = 0; $i < $length; $i++) {
            $char = $inner[$i];
            if ($char === '<' || $char === '(') {
                $depth++;
                $current .= $char;
            } elseif ($char === '>' || $char === ')') {
                $depth--;
                $current .= $char;
            } elseif ($char === ',' && $depth === 0) {
                $trimmed = trim($current);
                if ($trimmed !== '') {
                    $args[] = $trimmed;
                }
                $current = '';
            } else {
                $current .= $char;
            }
        }
        $trimmed = trim($current);
        if ($trimmed !== '') {
            $args[] = $trimmed;
        }
        return $args;
    }

    private static function structFields(array $args): array
    {
        $fields = [];
        foreach ($args as $arg) {
            $colon = strpos($arg, ':');
            if ($colon === false) {
                continue;
            }
            $name = trim(substr($arg, 0, $colon));
            $typeText = trim(substr($arg, $colon + 1));
            if ($name === '') {
                continue;
            }
            $fields[$name] = self::typeInfo($typeText);
        }
        return $fields;
    }

    /** One cell, given the parsed type descriptor. Driver-native bools/ints pass through; floats become JS numbers. */
    private static function coerce(mixed $value, array $info): mixed
    {
        if ($value === null || is_bool($value) || is_int($value)) {
            return $value;
        }
        if (is_float($value)) {
            return TypeConverter::jsNumber($value);
        }
        $kind = $info['kind'] ?? 'text';
        if ($kind === 'complex') {
            $decoded = is_string($value) ? self::decodeComplex($value) : $value;

            return match ($info['base']) {
                'array' => self::typedList($decoded, $info['element'] ?? []),
                'map' => self::typedMap($decoded, $info['value'] ?? []),
                'struct' => self::typedMap($decoded, $info['fields'] ?? null),
                default => self::untyped($decoded),
            };
        }
        if (! is_string($value)) {
            return self::untyped($value);
        }
        if ($kind === 'text') {
            return $value;
        }

        return match ($kind) {
            'number' => TypeConverter::jsNumber($value),
            'temporal' => Temporal::jsIso($value) ?? $value,
            'boolean' => strtolower($value) === 'true',
            'binary' => TypeConverter::nodeBuffer(TypeConverter::base64ToBytes($value)),
            default => $value,
        };
    }

    /** A JSON-decoded tree with every float made a JS number. */
    private static function untyped(mixed $value): mixed
    {
        return match (true) {
            is_float($value) => TypeConverter::jsNumber($value),
            is_array($value) => array_map(self::untyped(...), $value),
            default => $value,
        };
    }

    private static function typedList(mixed $decoded, array $element): mixed
    {
        if (! is_array($decoded) || ! array_is_list($decoded) || ($element['base'] ?? '') === '') {
            return self::untyped($decoded);
        }

        return array_map(static fn(mixed $item): mixed => self::coerce($item, $element), $decoded);
    }

    /** $types is one descriptor for every value (MAP) or a descriptor per key (STRUCT). */
    private static function typedMap(mixed $decoded, ?array $types): mixed
    {
        if (! is_array($decoded) || $types === null || (array_key_exists('base', $types) && $types['base'] === '')) {
            return self::untyped($decoded);
        }
        $perKey = ! array_key_exists('base', $types);
        $out = [];
        foreach ($decoded as $key => $item) {
            $out[$key] = self::coerce($item, $perKey ? ($types[$key] ?? []) : $types);
        }

        return $out;
    }

    private static function decodeComplex(string $value): mixed
    {
        $ok = false;
        $decoded = TypeConverter::tryDecodeJson($value, $ok);

        return $ok ? $decoded : $value;
    }
}
