<?php

declare(strict_types=1);

namespace Quill\Tests;

use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\RequiresPhpExtension;
use PHPUnit\Framework\TestCase;
use Quill\Database\CachedConnection;
use Quill\Database\ConnectionFactory;
use Quill\Exception\QuillRequestError;
use Quill\Quill;
use stdClass;

/**
 * query() reports every failure on its result. Nothing listens on port 1, so
 * the database and the metadata server here are real and unreachable.
 */
class QuillErrorTest extends TestCase
{
    use ReadsLogs;

    private const string CLIENT_ID = '000000000000000000000000';

    private function quill(): Quill
    {
        return new Quill('pk_test', 'postgresql', 'postgres://u:p@127.0.0.1:1/db', null, 'http://127.0.0.1:1');
    }

    /** @return array<string, array{array<string, mixed>, string}> */
    public static function invalidCalls(): array
    {
        return [
            'empty tenants' => [['tenants' => [], 'metadata' => ['task' => 'report']], 'You may not pass an empty tenants array.'],
            'empty flags' => [['tenants' => ['t'], 'flags' => [], 'metadata' => ['task' => 'report']], 'You may not pass an empty flags array.'],
            'no metadata' => [['tenants' => ['t']], 'Missing task.'],
            'no task' => [['tenants' => ['t'], 'metadata' => []], 'Missing task.'],
            'a task that is a path' => [['tenants' => ['t'], 'metadata' => ['task' => '../admin']], 'Invalid task.'],
            'preQueries without admin' => [['tenants' => ['t'], 'metadata' => ['task' => 'query', 'preQueries' => ['select 1']]], 'preQueries requires adminEnabled.'],
            'tenants in no known shape' => [['tenants' => [['id' => 1]], 'metadata' => ['task' => 'report']], 'Invalid format for tenants'],
        ];
    }

    /** @param array<string, mixed> $params */
    #[DataProvider('invalidCalls')]
    public function testQueryReturnsTheSdksOwnChecksAndDoesNotThrow(array $params, string $error): void
    {
        $this->assertEquals(['status' => 'error', 'error' => "Quill SDK: {$error}", 'data' => new stdClass()], $this->quill()->query($params));
        $this->assertSame("[quill] request sdk query: sdk: {$error}", $this->logs());
    }

    public function testAnUnreachableMetadataServerIsReportedWithoutItsAddress(): void
    {
        $result = $this->quill()->query([
            'tenants' => ['t'],
            'metadata' => ['task' => 'query-view', 'clientId' => self::CLIENT_ID, 'view' => 'select 1'],
        ]);

        $this->assertSame('error', $result['status']);
        $this->assertSame('Quill server: The connection failed.', $result['error']);
        $this->assertStringStartsWith('[quill] request metadata query-view: metadata: ', $this->logs());
        $this->assertStringContainsString('127.0.0.1', $this->logs());
    }

    /** @return array<string, array{string, string, string}> */
    public static function unreachableDatabases(): array
    {
        return [
            'postgres' => ['postgresql', 'postgres://u:p@127.0.0.1:1/db', 'PostgreSQL: Connection to database failed.'],
            'mysql' => ['mysql', 'mysql://u:p@127.0.0.1:1/db', 'MySQL: Connection to database failed.'],
        ];
    }

    #[DataProvider('unreachableDatabases')]
    #[RequiresPhpExtension('pdo_pgsql')]
    #[RequiresPhpExtension('mysqli')]
    public function testAnUnreachableDatabaseIsReportedWhenAStatementRunsAndTriedAgainOnTheNext(string $databaseType, string $url, string $public): void
    {
        // Constructing does not connect, so it does not throw.
        $connection = new CachedConnection($databaseType, ConnectionFactory::formatConfig($databaseType, $url));

        foreach ([1, 2] as $attempt) {
            try {
                $connection->query('select 1');
                $this->fail('expected the statement to fail');
            } catch (QuillRequestError $error) {
                $this->assertSame([$public, true], [$error->publicMessage, $error->unreachable]);
                $this->assertSame($attempt, substr_count($this->logs(), "[quill] request {$error->origin} connect: {$error->getMessage()}"));
            }
        }
    }

    /** @return array<string, array{string, bool}> */
    public static function requestedDatabaseTypes(): array
    {
        return [
            'Postgres' => ['Postgres', false],
            'postgres' => ['postgres', false],
            'PostgreSQL' => ['PostgreSQL', false],
            'another engine' => ['mysql', true],
        ];
    }

    #[DataProvider('requestedDatabaseTypes')]
    public function testOnlyAnotherEngineIsAMismatch(string $databaseType, bool $mismatched): void
    {
        // No statements, so nothing reaches the database.
        $results = (new \ReflectionMethod(Quill::class, 'runQueries'))->invoke($this->quill(), [], 'postgresql', $databaseType);

        $this->assertSame($mismatched, $results['dbMismatched'] ?? false);
    }

    public function testGenerateClientTokenThrowsARequestError(): void
    {
        try {
            $this->quill()->generateClientToken(self::CLIENT_ID, [['tenantField' => 'org_id', 'tenantIds' => ['acme']]], (int) (microtime(true) * 1000) + 60_000);
            $this->fail('expected the request to fail');
        } catch (QuillRequestError $error) {
            $this->assertSame(['metadata', 'Quill server: The connection failed.', true], [$error->origin, $error->publicMessage, $error->unreachable]);
            $this->assertSame("[quill] request metadata generate-client-token: {$error->getMessage()}", $this->logs());
        }
    }
}
