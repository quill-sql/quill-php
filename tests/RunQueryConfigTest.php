<?php

declare(strict_types=1);

namespace Quill\Tests;

use PHPUnit\Framework\TestCase;
use Quill\Database\CachedConnection;
use Quill\Database\DatabaseInterface;
use Quill\Quill;
use ReflectionMethod;
use ReflectionProperty;

class RunQueryConfigTest extends TestCase
{
    /**
     * @return array{Quill, object}
     */
    private function quillWithFakeDb(string $databaseType, string $url): array
    {
        $quill = new Quill('pk_test', $databaseType, $url, null, 'http://127.0.0.1:1');
        $fakeDb = new class implements DatabaseInterface {
            /** @var list<string> */
            public array $executedSqls = [];

            public function connect(array $config): void {}

            public function disconnect(): void {}

            public function query(string $query): array
            {
                $this->executedSqls[] = $query;
                return [
                    'fields' => [
                        ['name' => 'id', 'dataTypeID' => 23],
                        ['name' => 'secret', 'dataTypeID' => 1043],
                    ],
                    'rows' => [
                        ['id' => 1, 'secret' => 'hidden'],
                    ],
                ];
            }

            public function getSchemas(): array
            {
                return [];
            }

            public function getTablesBySchema(array $schemaNames): array
            {
                return [];
            }

            public function getColumnsByTable(string $schemaName, string $tableName): array
            {
                return [];
            }

            public function getForeignKeys(string $schemaName, string $tableName, string $primaryKey): array
            {
                return [];
            }

            public function getColumnInfoBySchema(string $schemaName, array $tables): array
            {
                return [];
            }
        };

        $targetProp = new ReflectionProperty(Quill::class, 'targetConnection');
        $cachedConnection = $targetProp->getValue($quill);
        $connProp = new ReflectionProperty(CachedConnection::class, 'connection');
        $connProp->setValue($cachedConnection, $fakeDb);

        return [$quill, $fakeDb];
    }

    public function testGetColumnsAndGetColumnsForSchemaUseApplyLimitForMssql(): void
    {
        [$quill, $fakeDb] = $this->quillWithFakeDb('mssql', 'mssql://u:p@127.0.0.1:1/db');
        $runQueries = new ReflectionMethod(Quill::class, 'runQueries');

        $columnsResult = $runQueries->invoke(
            $quill,
            ['select id, secret from customers;'],
            'mssql',
            'mssql',
            ['getColumns' => true],
        );

        $this->assertSame(['SELECT TOP 1000 id, secret from customers;'], $fakeDb->executedSqls);
        $this->assertSame('int4', $columnsResult['columns'][0]['fieldType']);

        $fakeDb->executedSqls = [];
        $schemaResult = $runQueries->invoke(
            $quill,
            [
                ['viewQuery' => 'select id from customers', 'isSelectStar' => true],
                ['viewQuery' => 'select id from orders;', 'isSelectStar' => true],
            ],
            'mssql',
            'mssql',
            ['getColumnsForSchema' => true, 'limitBy' => 5],
        );

        $this->assertSame(
            ['SELECT TOP 5 id from customers', 'SELECT TOP 5 id from orders;'],
            $fakeDb->executedSqls,
        );
        $this->assertCount(2, $schemaResult['queryResults']);

        // Without limitBy, viewQuery is passed through untouched (semicolons preserved, no trailing space).
        $fakeDb->executedSqls = [];
        $runQueries->invoke(
            $quill,
            [['viewQuery' => "SELECT ';' AS semi FROM customers;", 'isSelectStar' => true]],
            'postgresql',
            'postgresql',
            ['getColumnsForSchema' => true],
        );
        $this->assertSame(["SELECT ';' AS semi FROM customers;"], $fakeDb->executedSqls);
    }

    public function testOverridePostWithConvertDatatypesAndFieldsToRemove(): void
    {
        [$quill, $fakeDb] = $this->quillWithFakeDb('postgresql', 'postgres://u:p@127.0.0.1:1/db');

        $response = $quill->query([
            'tenants' => ['QUILL_ALL_TENANTS'],
            'adminEnabled' => true,
            'metadata' => [
                'task' => 'query',
                'preQueries' => ['SELECT id, secret FROM customers;'],
                'databaseType' => 'PostgreSQL',
                'runQueryConfig' => [
                    'overridePost' => true,
                    'limitThousand' => true,
                    'fieldsToRemove' => ['secret'],
                    'convertDatatypes' => true,
                ],
            ],
        ]);

        $this->assertSame(['SELECT id, secret FROM customers limit 1000'], $fakeDb->executedSqls);
        $this->assertSame('success', $response['status']);
        $this->assertCount(1, $response['data']['queryResults']);
        $this->assertCount(1, $response['data']['queryResults'][0]['fields']);
        $this->assertSame('id', $response['data']['queryResults'][0]['fields'][0]['name']);
        $this->assertSame('int4', $response['data']['queryResults'][0]['fields'][0]['fieldType']);
        $this->assertSame([['id' => 1]], $response['data']['queryResults'][0]['rows']);
    }
}
