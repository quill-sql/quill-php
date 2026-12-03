<?php

declare(strict_types=1);

namespace Quill\Database;

/**
 * The catalog half of DatabaseInterface, shared by every adapter: each one
 * supplies its information_schema SQL and the row keys that SQL returns, and
 * the traversal (schemas → tables → columns, two-pass foreign keys, column
 * info per table) lives here once.
 */
abstract class AbstractDatabase implements DatabaseInterface
{
    /** Row keys returned by the catalog SQL. Override where the dialect differs. */
    protected const string SCHEMA_KEY = 'schema_name';

    protected const string TABLE_KEY = 'table_name';

    protected const string TABLE_SCHEMA_KEY = 'table_schema';

    protected const string COLUMN_KEY = 'column_name';

    protected const string INFO_NAME_KEY = 'columnName';

    protected const string INFO_TYPE_KEY = 'fieldType';

    abstract public static function schemasSql(): string;

    abstract public static function tablesSql(string $schema): string;

    abstract public static function columnsSql(string $schemaName, string $tableName): string;

    abstract public static function columnInfoSql(string $schemaName, string $tableName): string;

    /** Postgres OID for a catalog data type name. */
    abstract public static function catalogTypeToOid(string $dataType): int;

    /** Null when the dialect has no foreign-key heuristic (the lookup returns []). */
    public static function foreignKeysSql(string $schemaName, string $tableName, string $primaryKey): ?string
    {
        return null;
    }

    public static function foreignKeysFallbackSql(string $schemaName, string $tableName, string $primaryKey): ?string
    {
        return null;
    }

    public function getSchemas(): array
    {
        return $this->columnValues(static::schemasSql(), static::SCHEMA_KEY);
    }

    public function getTablesBySchema(array $schemaNames): array
    {
        $tables = [];
        foreach ($schemaNames as $schema) {
            array_push($tables, ...static::tablesFromRows($this->rows(static::tablesSql((string) $schema)), (string) $schema));
        }

        return $tables;
    }

    public function getColumnsByTable(string $schemaName, string $tableName): array
    {
        return $this->columnValues(static::columnsSql($schemaName, $tableName), static::COLUMN_KEY);
    }

    public function getForeignKeys(string $schemaName, string $tableName, string $primaryKey): array
    {
        $sql = static::foreignKeysSql($schemaName, $tableName, $primaryKey);
        if ($sql === null) {
            return [];
        }
        $keys = static::reduceForeignKeys($this->columnValues($sql, static::COLUMN_KEY), true);
        $fallback = static::foreignKeysFallbackSql($schemaName, $tableName, $primaryKey);
        if ($keys === [] && $fallback !== null) {
            return static::reduceForeignKeys($this->columnValues($fallback, static::COLUMN_KEY), false);
        }

        return $keys;
    }

    public function getColumnInfoBySchema(string $schemaName, array $tables): array
    {
        $all = [];
        foreach ($tables as $table) {
            $schema = self::text($table['schemaName'] ?? $table['schema_name'] ?? $schemaName);
            $name = self::text($table['tableName'] ?? $table['table_name'] ?? '');
            $all[] = static::tableColumnInfo($schema, $name, $this->rows(static::columnInfoSql($schema, $name)));
        }

        return $all;
    }

    /**
     * @param array<int, array<string, mixed>> $rows
     * @return array<int, array<string, string>>
     */
    public static function tablesFromRows(array $rows, string $schema = ''): array
    {
        return array_map(static fn(array $row): array => static::tableEntry($row, $schema), $rows);
    }

    /**
     * @param array<int, array<string, mixed>> $rows
     * @return array{tableName: string, displayName: string, columns: array<int, array{columnName: string, displayName: string, dataTypeID: int, fieldType: string}>}
     */
    public static function tableColumnInfo(string $schemaName, string $tableName, array $rows): array
    {
        $qualified = $schemaName . '.' . $tableName;

        return [
            'tableName' => $qualified,
            'displayName' => $qualified,
            'columns' => array_map(static function (array $row): array {
                $name = self::text($row[static::INFO_NAME_KEY] ?? null);
                $type = self::text($row[static::INFO_TYPE_KEY] ?? null);

                return ['columnName' => $name, 'displayName' => $name, 'dataTypeID' => static::catalogTypeToOid($type), 'fieldType' => $type];
            }, $rows),
        ];
    }

    /**
     * The first pass drops `id` and `_id_` before deduping; the fallback only dedupes.
     *
     * @param array<int, string> $columnNames
     * @return array<int, string>
     */
    public static function reduceForeignKeys(array $columnNames, bool $firstPass): array
    {
        if ($firstPass) {
            $columnNames = array_filter($columnNames, static fn(string $key): bool => $key !== 'id' && $key !== '_id_');
        }

        return array_values(array_unique($columnNames));
    }

    /** @param array<string, mixed> $row */
    protected static function tableEntry(array $row, string $schema): array
    {
        return [
            'tableName' => self::text($row[static::TABLE_KEY] ?? null),
            'schemaName' => self::text($row[static::TABLE_SCHEMA_KEY] ?? $schema),
        ];
    }

    /** @return array<int, array<string, mixed>> */
    protected function rows(string $sql): array
    {
        return $this->query($sql)['rows'];
    }

    /** @return array<int, string> */
    protected function columnValues(string $sql, string $key): array
    {
        return array_map(static fn(array $row): string => self::text($row[$key] ?? null), $this->rows($sql));
    }

    protected static function text(mixed $value): string
    {
        return match (true) {
            is_string($value) => $value,
            is_bool($value) => $value ? 'true' : 'false',
            is_int($value), is_float($value) => (string) $value,
            default => '',
        };
    }
}
