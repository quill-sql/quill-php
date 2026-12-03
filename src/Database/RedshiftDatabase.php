<?php

declare(strict_types=1);

namespace Quill\Database;

/**
 * Redshift speaks the Postgres wire protocol, so this is PostgreSQLDatabase with
 * svv_* catalog queries and Redshift's text type names in place of pg_type lookups.
 */
class RedshiftDatabase extends PostgreSQLDatabase
{
    /** svv_all_tables and svv_columns use these keys rather than information_schema's. */
    protected const string TABLE_SCHEMA_KEY = 'schema_name';

    protected const string INFO_NAME_KEY = 'column_name';

    protected const string INFO_TYPE_KEY = 'data_type';

    /** svv_columns data_type text → Postgres OID. Case-insensitive; unknown (and empty) is varchar 1043. */
    public const array REDSHIFT_TYPE_MAP = [
        'bigint' => 20, 'int8' => 20,
        'boolean' => 16, 'bool' => 16,
        'character' => 1042, 'char' => 1042, 'bpchar' => 1042,
        'character varying' => 1043, 'varchar' => 1043,
        'date' => 1082,
        'double precision' => 701, 'float8' => 701,
        'real' => 700, 'float4' => 700,
        'integer' => 23, 'int' => 23, 'int4' => 23,
        'smallint' => 21, 'int2' => 21,
        'numeric' => 1700, 'decimal' => 1700,
        'timestamp without time zone' => 1114, 'timestamp' => 1114,
        'timestamp with time zone' => 1184, 'timestamptz' => 1184,
        'time without time zone' => 1083, 'time' => 1083,
        'time with time zone' => 1266, 'timetz' => 1266,
        'varbyte' => 17, 'binary' => 17, 'hllsketch' => 17,
        'geometry' => 25, 'geography' => 25,
        'super' => 114,
    ];

    /** One backslash in the LIKE pattern, which is what the JS string literal sends. */
    public const string SCHEMAS_SQL = "\n    SELECT schema_name\n    FROM svv_all_schemas\n    WHERE database_name = current_database()\n      AND schema_name NOT LIKE 'pg\\_%'\n      AND schema_name <> 'information_schema'\n    ORDER BY schema_name;\n";

    /** Same keys as ConnectionFactory::formatPostgresConfig, including rawurldecode. */
    public static function formatConfig(string $connectionString): array
    {
        return ConnectionFactory::formatPostgresConfig($connectionString);
    }

    public static function schemasSql(): string
    {
        return self::SCHEMAS_SQL;
    }

    public static function tablesSql(string $schema): string
    {
        return "\nSELECT \n    schema_name, \n    table_name \nFROM \n    svv_all_tables \nWHERE \n    schema_name = '{$schema}';\n      ";
    }

    public static function columnsSql(string $schemaName, string $tableName): string
    {
        return "\n    SELECT column_name\n    FROM svv_columns\n    WHERE table_schema = '{$schemaName}'\n      AND table_name = '{$tableName}'\n    ORDER BY ordinal_position;\n  ";
    }

    public static function columnInfoSql(string $schemaName, string $tableName): string
    {
        return "\n        SELECT column_name, data_type, ordinal_position\n        FROM svv_columns\n        WHERE table_schema = '{$schemaName}'\n          AND table_name = '{$tableName}'\n        ORDER BY ordinal_position;\n      ";
    }

    public static function catalogTypeToOid(string $dataType): int
    {
        return self::REDSHIFT_TYPE_MAP[strtolower($dataType)] ?? 1043;
    }

    protected static function oidForNativeType(string $nativeType): int
    {
        return self::catalogTypeToOid($nativeType);
    }

    protected static function isBinaryType(int $oid, string $nativeType): bool
    {
        return $oid === 17 || (self::REDSHIFT_TYPE_MAP[strtolower($nativeType)] ?? null) === 17;
    }
}
