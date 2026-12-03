<?php

declare(strict_types=1);

namespace Quill\Database;

use Quill\Exception\ConfigurationException;

class ConnectionFactory
{
    public static function createConnection(string $databaseType, array $config): DatabaseInterface
    {
        $database = match (self::normalizeType($databaseType)) {
            'mysql' => new MySQLDatabase(),
            'postgresql' => new PostgreSQLDatabase(),
            'redshift' => new RedshiftDatabase(),
            'snowflake' => new SnowflakeDatabase(),
            'bigquery' => new BigQueryDatabase(),
            'clickhouse' => new ClickHouseDatabase(),
            'mssql' => new MssqlDatabase(),
            'databricks' => new DatabricksDatabase(),
            default => throw new ConfigurationException("Unsupported database type: {$databaseType}"),
        };
        $database->connect($config);
        return $database;
    }

    public static function formatConfig(string $databaseType, string $connectionString): array
    {
        return match (self::normalizeType($databaseType)) {
            'mysql' => self::formatMysqlConfig($connectionString),
            'postgresql' => self::formatPostgresConfig($connectionString),
            'redshift' => RedshiftDatabase::formatConfig($connectionString),
            'snowflake' => SnowflakeDatabase::formatConfig($connectionString),
            'bigquery' => BigQueryDatabase::formatConfig($connectionString),
            'clickhouse' => ClickHouseDatabase::formatConfig($connectionString),
            'mssql' => MssqlDatabase::formatConfig($connectionString),
            'databricks' => DatabricksDatabase::formatConfig($connectionString),
            default => throw new ConfigurationException("Unsupported database type: {$databaseType}"),
        };
    }

    public static function normalizeType(string $databaseType): string
    {
        $type = strtolower($databaseType);
        if ($type === 'postgres') {
            return 'postgresql';
        }
        return $type;
    }

    public static function formatMysqlConfig(string $connectionString): array
    {
        return MySQLDatabase::formatConfig($connectionString);
    }

    public static function formatPostgresConfig(string $connectionString): array
    {
        $parsedUrl = parse_url($connectionString);
        $queryParams = [];
        if (!empty($parsedUrl['query'])) {
            parse_str($parsedUrl['query'], $queryParams);
        }

        // rawurldecode like node's pg does (so `p%40ss` -> `p@ss`; plain values are unchanged)
        return [
            'host' => $parsedUrl['host'] ?? '',
            'user' => rawurldecode($parsedUrl['user'] ?? ''),
            'password' => rawurldecode($parsedUrl['pass'] ?? ''),
            'database' => rawurldecode(ltrim($parsedUrl['path'] ?? '', '/')),
            'port' => $parsedUrl['port'] ?? '5432',
            'options' => $queryParams,
        ];
    }
}
