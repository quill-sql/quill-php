<?php

declare(strict_types=1);

namespace Quill\Database;

use DateTimeInterface;
use Google\Cloud\BigQuery\BigQueryClient;
use JsonException;
use LogicException;
use Psr\Http\Message\StreamInterface;
use Quill\Exception\ConfigurationException;
use Quill\Exception\ConnectionException;
use Quill\Helpers\Temporal;
use Quill\Helpers\TextHelper;
use Quill\Helpers\TypeConverter;

class BigQueryDatabase extends AbstractDatabase
{
    protected const string INFO_TYPE_KEY = 'dataType';

    private ?BigQueryClient $client = null;

    private const array TYPE_TO_OID = [
        'VARCHAR' => 1043,
        'INTEGER' => 23,
        'FLOAT' => 700,
        'TIMESTAMP' => 1114,
        'DATE' => 1082,
        'BOOL' => 16,
    ];

    /**
     * Connection string is `{datasetName}{serviceAccountJson}`, split at the first `{`.
     *
     * @return array{datasetName: string, projectId: string, credentials: array}
     */
    public static function formatConfig(string $connectionString): array
    {
        $jsonStartIndex = strpos($connectionString, '{');
        if ($jsonStartIndex === false) {
            throw new ConfigurationException('invalid input string. No JSON data found');
        }

        $datasetName = trim(substr($connectionString, 0, $jsonStartIndex));
        $jsonString = substr($connectionString, $jsonStartIndex);

        try {
            $serviceAccount = json_decode($jsonString, true, 512, JSON_THROW_ON_ERROR);
        } catch (JsonException $e) {
            throw new ConfigurationException('failed to parse JSON string: ' . $e->getMessage(), $e->getCode(), $e);
        }

        if (!is_array($serviceAccount)) {
            throw new ConfigurationException('failed to parse JSON string: JSON value is not an object');
        }

        $projectId = $serviceAccount['project_id'] ?? null;
        $privateKey = $serviceAccount['private_key'] ?? null;
        if (!is_string($projectId) || $projectId === '' || !is_string($privateKey) || $privateKey === '') {
            throw new ConfigurationException('invalid service account JSON. Required fields are missing');
        }

        return [
            'datasetName' => $datasetName,
            'projectId' => $projectId,
            'credentials' => $serviceAccount,
        ];
    }

    public function connect(array $config): void
    {
        $clientClass = BigQueryClient::class;
        if (!class_exists($clientClass)) {
            throw new ConnectionException(
                'The composer package google/cloud-bigquery is required to connect to BigQuery.',
            );
        }

        $this->client = new $clientClass([
            'projectId' => $config['projectId'],
            'keyFile' => $config['credentials'],
        ]);
    }

    public function disconnect(): void
    {
        $this->client = null;
    }

    public function query(string $query): array
    {
        $client = $this->client();
        $results = $client->runQuery($client->query($query));
        $results->waitUntilComplete();
        $info = $results->info();
        $schema = $info['schema']['fields'] ?? [];

        $rawRows = [];
        foreach ($results->rows() as $row) {
            $rawRows[] = $row;
        }

        return self::formatResults($schema, $rawRows);
    }

    /**
     * Empty results are fields [] and rows [], matching Node. Otherwise rows follow schema order.
     *
     * @param array<int, array> $schema
     * @param array<int, array> $rawRows
     */
    public static function formatResults(array $schema, array $rawRows): array
    {
        if ($rawRows === []) {
            return ['fields' => [], 'rows' => []];
        }

        $rows = self::convertBigQueryRows($schema, $rawRows);
        return [
            'fields' => self::bigQueryFields($schema, $rows),
            'rows' => $rows,
        ];
    }

    /**
     * @param array<int, array> $schema
     * @param array<int, array> $rawRows
     */
    public static function convertBigQueryRows(array $schema, array $rawRows): array
    {
        $plans = [];
        foreach ($schema as $field) {
            $plans[$field['name']] = self::fieldPlan($field);
        }

        $rows = [];
        foreach ($rawRows as $raw) {
            if (!is_array($raw)) {
                $raw = [];
            }
            $row = [];
            if ($schema === []) {
                foreach ($raw as $key => $value) {
                    $row[$key] = $value;
                }
            } else {
                foreach ($plans as $name => $plan) {
                    $row[$name] = self::convertPlanned($raw[$name] ?? null, $plan);
                }
            }
            $rows[] = $row;
        }
        return $rows;
    }

    /**
     * A schema field with the per-cell decisions made once: upper-cased type, repeated flag, child plans.
     *
     * @param array|string|null $field
     * @return array{type: string, repeated: bool, fields: array<string, array>|null}|null
     */
    private static function fieldPlan($field): ?array
    {
        if (is_string($field)) {
            $field = ['type' => $field];
        }
        if ($field === null) {
            return null;
        }
        $children = null;
        if (is_array($field['fields'] ?? null) && $field['fields'] !== []) {
            $children = [];
            foreach ($field['fields'] as $child) {
                $children[$child['name']] = self::fieldPlan($child);
            }
        }

        return ['type' => strtoupper((string) ($field['type'] ?? '')), 'repeated' => self::isRepeated($field), 'fields' => $children];
    }

    private static function convertPlanned($value, ?array $plan)
    {
        if ($plan === null) {
            return $value;
        }
        if ($value === null) {
            return $plan['repeated'] ? [] : null;
        }
        if ($plan['repeated']) {
            if (!is_array($value) || !array_is_list($value)) {
                return $value;
            }
            $item = $plan;
            $item['repeated'] = false;
            $out = [];
            foreach ($value as $v) {
                $out[] = self::convertPlanned($v, $item);
            }
            return $out;
        }

        $value = self::unwrapValue($value);
        if ($value === null) {
            return null;
        }

        return match ($plan['type']) {
            'INTEGER', 'INT64' => self::bigQueryInteger($value),
            'FLOAT', 'FLOAT64' => self::bigQueryFloat($value),
            'NUMERIC', 'BIGNUMERIC' => self::bigQueryNumeric($value),
            'BYTES' => self::bigQueryBytes($value),
            'DATE' => ['value' => self::bigQueryDateText($value)],
            'TIME' => ['value' => self::bigQueryTimeText($value)],
            'DATETIME' => ['value' => self::bigQueryDateTimeText($value)],
            'TIMESTAMP' => ['value' => self::bigQueryTimestampText($value)],
            'GEOGRAPHY' => ['value' => self::bigQueryText($value)],
            'RECORD', 'STRUCT' => self::convertPlannedRecord($value, $plan['fields']),
            default => $value,
        };
    }

    /** @param array<string, array>|null $children */
    private static function convertPlannedRecord($value, ?array $children)
    {
        if (!is_array($value)) {
            return $value;
        }
        if ($children === null) {
            $out = [];
            foreach ($value as $key => $child) {
                $out[$key] = $child;
            }
            return $out;
        }
        $out = [];
        foreach ($children as $name => $plan) {
            $out[$name] = self::convertPlanned($value[$name] ?? null, $plan);
        }
        return $out;
    }

    /**
     * Each field starts at varchar (1043). The first non-null cell sets dataTypeID.
     *
     * @param array<int, array> $schema
     * @param array<int, array> $rows
     */
    public static function bigQueryFields(array $schema, array $rows): array
    {
        $fields = [];
        if ($schema === [] && $rows !== []) {
            foreach ($rows[0] as $name => $_) {
                $fields[] = ['name' => (string) $name, 'dataTypeID' => 1043];
            }
        } else {
            foreach ($schema as $field) {
                $fields[] = ['name' => $field['name'], 'dataTypeID' => 1043];
            }
        }

        foreach ($fields as $i => $field) {
            foreach ($rows as $row) {
                if (!array_key_exists($field['name'], $row) || $row[$field['name']] === null) {
                    continue;
                }
                $fields[$i]['dataTypeID'] = self::inferType($row[$field['name']]);
                break;
            }
        }

        return $fields;
    }

    /**
     * @param mixed $value Plain PHP value. Client value objects are unwrapped via get().
     * @param array|string|null $field Schema array (type, mode, fields) or a type-name string.
     * @return mixed
     */
    public static function convertBigQueryCell($value, $field = null)
    {
        return self::convertPlanned($value, self::fieldPlan($field));
    }

    /**
     * Node/Go inferType. Integers are 23, other floats are 700, date-shaped text uses postgres OIDs.
     *
     * @param mixed $elem
     */
    public static function inferType($elem): int
    {
        if (is_bool($elem)) {
            return 1043;
        }
        if (is_int($elem)) {
            return 23;
        }
        if (is_float($elem)) {
            return 700;
        }
        if (is_array($elem)) {
            if (array_key_exists('value', $elem) && is_string($elem['value'])) {
                return self::inferBigQueryText($elem['value']);
            }
            return 1043;
        }
        if (is_string($elem)) {
            return self::inferBigQueryText($elem);
        }
        return 1043;
    }

    public static function catalogTypeToOid(string $bigQueryType): int
    {
        $key = strtoupper($bigQueryType);
        return self::TYPE_TO_OID[$key] ?? 1043;
    }

    public static function tablesSql(string $schema): string
    {
        return "SELECT table_name FROM {$schema}.INFORMATION_SCHEMA.TABLES WHERE table_type = 'BASE TABLE' OR table_type = 'VIEW' OR table_type = 'MATERIALIZED VIEW'";
    }

    public static function columnsSql(string $schemaName, string $tableName): string
    {
        return "SELECT column_name FROM {$schemaName}.INFORMATION_SCHEMA.COLUMNS WHERE table_name = '{$tableName}'";
    }

    public static function columnInfoSql(string $schemaName, string $tableName): string
    {
        return "SELECT column_name AS columnName, data_type AS dataType\n"
            . "FROM {$schemaName}.INFORMATION_SCHEMA.COLUMNS\n"
            . "WHERE table_name = '{$tableName}'\n"
            . 'ORDER BY ordinal_position';
    }

    public static function foreignKeysSql(string $schemaName, string $tableName, string $primaryKey): string
    {
        $depluralized = TextHelper::depluralize($tableName);
        $capitalized = TextHelper::capitalize($primaryKey);

        return "SELECT column_name FROM {$schemaName}.INFORMATION_SCHEMA.COLUMNS\n"
            . "WHERE table_name != '{$tableName}'\n"
            . "AND (column_name = '{$primaryKey}'\n"
            . "OR column_name = '{$depluralized}_{$primaryKey}'\n"
            . "OR column_name = '{$depluralized}{$capitalized}')";
    }

    public static function foreignKeysFallbackSql(string $schemaName, string $tableName, string $primaryKey): string
    {
        $depluralized = TextHelper::depluralize($tableName);
        $capitalized = TextHelper::capitalize($primaryKey);

        return "SELECT column_name FROM {$schemaName}.INFORMATION_SCHEMA.COLUMNS\n"
            . "WHERE table_name != '{$tableName}'\n"
            . "AND (column_name LIKE '{$depluralized}%'\n"
            . "OR column_name LIKE '%_id'\n"
            . "OR column_name LIKE '%Id'\n"
            . "OR column_name LIKE '%_{$primaryKey}'\n"
            . "OR column_name LIKE '%{$capitalized}')";
    }

    /** Datasets come from the client API, not SQL. */
    public static function schemasSql(): string
    {
        throw new LogicException('BigQuery lists datasets through BigQueryClient::datasets()');
    }

    public function getSchemas(): array
    {
        $filtered = [];
        foreach ($this->client()->datasets() as $dataset) {
            $id = $dataset->id();
            if ($id !== null && $id !== '') {
                $filtered[] = $id;
            }
        }
        return $filtered;
    }

    private function client(): BigQueryClient
    {
        if (!$this->client instanceof BigQueryClient) {
            throw new ConnectionException('BigQuery is not connected.');
        }
        return $this->client;
    }




    /**
     * @param mixed $value
     * @return mixed
     */
    private static function unwrapValue($value)
    {
        if (!is_object($value) || $value instanceof DateTimeInterface) {
            return $value;
        }
        if (method_exists($value, 'get')) {
            return $value->get();
        }
        return $value;
    }

    /**
     * @param mixed $value
     * @return mixed
     */
    private static function bigQueryInteger($value)
    {
        if (is_int($value) || is_float($value) || (is_string($value) && is_numeric($value))) {
            return TypeConverter::jsNumber($value);
        }
        return $value;
    }

    /**
     * @param mixed $value
     * @return mixed
     */
    private static function bigQueryFloat($value)
    {
        if (is_int($value) || is_float($value) || (is_string($value) && is_numeric($value))) {
            return TypeConverter::jsNumber($value);
        }
        return $value;
    }

    /**
     * Big.js / big.Rat FloatString(38): fixed-point, trailing zeros removed.
     * PHP has no rational type; decimal strings and ints are normalized the same way.
     *
     * @param mixed $value
     * @return mixed
     */
    private static function bigQueryNumeric($value)
    {
        if (is_int($value)) {
            return (string) $value;
        }
        if (!is_string($value) || preg_match('/^[+-]?\d+(\.\d+)?$/', $value) !== 1) {
            return $value;
        }
        return self::normalizeNumericString($value);
    }

    private static function normalizeNumericString(string $text): string
    {
        $negative = false;
        if ($text[0] === '+' || $text[0] === '-') {
            $negative = $text[0] === '-';
            $text = substr($text, 1);
        }

        $parts = explode('.', $text, 2);
        $whole = ltrim($parts[0], '0');
        if ($whole === '') {
            $whole = '0';
        }
        $frac = $parts[1] ?? '';

        if (strlen($frac) > 38) {
            $roundUp = $frac[38] >= '5';
            $frac = substr($frac, 0, 38);
            if ($roundUp) {
                $prefix = $whole === '0' ? '' : $whole;
                $digits = $prefix . $frac;
                if ($digits === '') {
                    $digits = '0';
                }
                $bumped = self::incrementDigits($digits);
                if (strlen($bumped) <= 38) {
                    $frac = str_pad($bumped, 38, '0', STR_PAD_LEFT);
                    $whole = '0';
                } else {
                    $whole = substr($bumped, 0, strlen($bumped) - 38);
                    $frac = substr($bumped, -38);
                }
            }
        }

        $frac = rtrim($frac, '0');
        $out = $frac === '' ? $whole : $whole . '.' . $frac;
        if ($out === '0') {
            return '0';
        }
        return $negative ? '-' . $out : $out;
    }

    private static function incrementDigits(string $digits): string
    {
        $chars = str_split($digits);
        for ($i = count($chars) - 1; $i >= 0; $i--) {
            if ($chars[$i] !== '9') {
                $chars[$i] = chr(ord($chars[$i]) + 1);
                return implode('', $chars);
            }
            $chars[$i] = '0';
        }
        return '1' . implode('', $chars);
    }

    /**
     * @param mixed $value
     * @return mixed
     */
    private static function bigQueryBytes($value)
    {
        if ($value instanceof StreamInterface) {
            if ($value->isSeekable()) {
                $value->rewind();
            }
            $value = $value->getContents();
        }
        if (!is_string($value)) {
            return $value;
        }
        return TypeConverter::nodeBuffer($value);
    }

    private static function bigQueryDateText($value): string
    {
        if ($value instanceof DateTimeInterface) {
            return $value->format('Y-m-d');
        }
        return self::bigQueryText($value);
    }

    private static function bigQueryTimeText($value): string
    {
        if ($value instanceof DateTimeInterface) {
            return self::formatClock(
                (int) $value->format('H'),
                (int) $value->format('i'),
                (int) $value->format('s'),
                (int) $value->format('u'),
            );
        }
        return self::bigQueryText($value);
    }

    private static function bigQueryDateTimeText($value): string
    {
        if ($value instanceof DateTimeInterface) {
            return $value->format('Y-m-d') . 'T' . self::formatClock(
                (int) $value->format('H'),
                (int) $value->format('i'),
                (int) $value->format('s'),
                (int) $value->format('u'),
            );
        }
        return self::bigQueryText($value);
    }

    private static function formatClock(int $hour, int $minute, int $second, int $microsecond): string
    {
        $text = sprintf('%02d:%02d:%02d', $hour, $minute, $second);
        if ($microsecond === 0) {
            return $text;
        }
        return $text . '.' . rtrim(sprintf('%06d', $microsecond), '0');
    }

    private static function bigQueryTimestampText($value): string
    {
        if (!$value instanceof DateTimeInterface) {
            return self::bigQueryText($value);
        }
        $micros = (int) $value->format('u');
        $base = Temporal::utcStamp($value);
        if ($micros % 1000 !== 0) {
            return sprintf('%s.%06dZ', $base, $micros);
        }
        return sprintf('%s.%03dZ', $base, intdiv($micros, 1000));
    }

    /**
     * @param mixed $value
     */
    private static function bigQueryText($value): string
    {
        if (is_string($value)) {
            return $value;
        }
        if (is_bool($value)) {
            return $value ? 'true' : 'false';
        }
        if (is_int($value) || is_float($value)) {
            return (string) $value;
        }
        if (is_object($value) && method_exists($value, '__toString')) {
            return (string) $value;
        }
        $encoded = json_encode($value);
        return $encoded === false ? '' : $encoded;
    }

    private static function inferBigQueryText(string $value): int
    {
        if (preg_match('/^\d{4}-\d{2}-\d{2}$/', $value) === 1) {
            return 1082;
        }
        if (preg_match('/^\d{2}\/\d{2}\/\d{2,4}$/', $value) === 1) {
            return 1082;
        }
        if (preg_match('/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?$/', $value) === 1) {
            return 1114;
        }
        if (preg_match('/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$/', $value) === 1) {
            return 1184;
        }
        if (preg_match('/^\d{2}:\d{2}:\d{2}$/', $value) === 1) {
            return 1083;
        }
        return 1043;
    }

    private static function isRepeated(?array $field): bool
    {
        if ($field === null) {
            return false;
        }
        if (!empty($field['repeated'])) {
            return true;
        }
        return isset($field['mode']) && strtoupper((string) $field['mode']) === 'REPEATED';
    }
}
