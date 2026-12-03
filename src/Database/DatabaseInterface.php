<?php

declare(strict_types=1);

namespace Quill\Database;

use Quill\Exception\ConfigurationException;
use Quill\Exception\ConnectionException;
use Quill\Exception\QueryException;

/**
 * One warehouse. Results use the node-postgres shape so the frontend sees the
 * same JSON whichever SDK produced it.
 *
 * @phpstan-type Field array{name: string, dataTypeID: int}
 * @phpstan-type Row array<string, mixed>
 * @phpstan-type QueryResult array{fields: list<Field>, rows: list<Row>}
 * @phpstan-type TableRef array{tableName: string, schemaName: string}
 * @phpstan-type ColumnInfo array{columnName: string, displayName: string, dataTypeID: int, fieldType: string}
 * @phpstan-type TableInfo array{tableName: string, displayName: string, columns: list<ColumnInfo>}
 */
interface DatabaseInterface
{
    /**
     * Store (or open) the connection described by the adapter's formatConfig() output.
     *
     * @param array<string, mixed> $config
     *
     * @throws ConfigurationException|ConnectionException
     */
    public function connect(array $config): void;

    public function disconnect(): void;

    /**
     * @return QueryResult
     *
     * @throws ConnectionException|QueryException
     */
    public function query(string $query): array;

    /** @return list<string> */
    public function getSchemas(): array;

    /**
     * @param list<string> $schemaNames
     * @return list<TableRef>
     */
    public function getTablesBySchema(array $schemaNames): array;

    /** @return list<string> */
    public function getColumnsByTable(string $schemaName, string $tableName): array;

    /** @return list<string> candidate foreign-key column names in other tables of the schema */
    public function getForeignKeys(string $schemaName, string $tableName, string $primaryKey): array;

    /**
     * @param list<TableRef|array{tableName: string}> $tables
     * @return list<TableInfo>
     */
    public function getColumnInfoBySchema(string $schemaName, array $tables): array;
}
