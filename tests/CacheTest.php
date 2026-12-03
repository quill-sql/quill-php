<?php

declare(strict_types=1);

namespace Quill\Tests;

use PHPUnit\Framework\TestCase;
use Predis\Client as RedisClient;
use Quill\Database\CachedConnection;
use Quill\Database\DatabaseInterface;
use Quill\Quill;
use ReflectionClass;
use ReflectionMethod;

class MemoryCache extends RedisClient
{
    /** @var array<string, array{0: string, 1: int}> */
    public array $kv = [];

    /** @var array<string, array<string, float>> */
    public array $zsets = [];

    /** @var array<string, array<string, true>> */
    public array $sets = [];

    /** @var list<string> */
    public array $deleted = [];

    /** @var array<string, int> */
    public array $expires = [];

    public int $now = 0;

    public bool $down = false;

    public function __construct()
    {
    }

    public function disconnect(): void
    {
    }

    public function get(string $key): ?string
    {
        return $this->command('get', [$key]);
    }

    public function set(string $key, string $value, ?string $flag = null, ?int $ttl = null): mixed
    {
        return $this->command('set', [$key, $value, $flag, $ttl]);
    }

    public function del(mixed $keys): int
    {
        return $this->command('del', [$keys]);
    }

    public function pipeline(mixed ...$arguments): object
    {
        return new class ($this) {
            public function __construct(private MemoryCache $cache)
            {
            }

            public function __call(string $command, array $arguments): mixed
            {
                return $this->cache->command(strtolower($command), $arguments);
            }

            public function execute(): array
            {
                return [];
            }
        };
    }

    public function __call($commandID, $arguments)
    {
        return $this->command(strtolower((string) $commandID), $arguments);
    }

    public function command(string $command, array $arguments): mixed
    {
        if ($this->down && ($command === 'get' || $command === 'set')) {
            throw new \RuntimeException('redis is down');
        }
        if ($command === 'get') {
            $entry = $this->kv[$arguments[0]] ?? null;
            if ($entry === null || $entry[1] <= $this->now) {
                return null;
            }

            return $entry[0];
        }
        if ($command === 'set') {
            $ttl = $arguments[3] ?? 1_000_000_000;
            $this->kv[$arguments[0]] = [$arguments[1], $this->now + (int) $ttl];

            return 'OK';
        }
        if ($command === 'del') {
            $keys = is_array($arguments[0]) ? $arguments[0] : $arguments;
            foreach ($keys as $key) {
                unset($this->kv[$key], $this->zsets[$key], $this->sets[$key]);
                $this->deleted[] = (string) $key;
            }

            return count($keys);
        }
        if ($command === 'sadd') {
            $this->sets[$arguments[0]][$arguments[1]] = true;

            return 1;
        }
        if ($command === 'smembers') {
            return array_keys($this->sets[$arguments[0]] ?? []);
        }
        if ($command === 'expire') {
            $this->expires[$arguments[0]] = $this->now + (int) $arguments[1];

            return 1;
        }
        if ($command === 'zadd') {
            foreach ($arguments[1] as $member => $score) {
                $this->zsets[$arguments[0]][(string) $member] = (float) $score;
            }

            return 1;
        }
        if ($command === 'zremrangebyscore') {
            $ceiling = (float) $arguments[2];
            foreach ($this->zsets[$arguments[0]] ?? [] as $member => $score) {
                if ($score <= $ceiling) {
                    unset($this->zsets[$arguments[0]][$member]);
                }
            }

            return 1;
        }
        if ($command === 'zrangebyscore') {
            if (isset($this->expires[$arguments[0]]) && $this->expires[$arguments[0]] <= $this->now) {
                return [];
            }
            $raw = (string) $arguments[1];
            $exclusive = str_starts_with($raw, '(');
            $bound = (float) ltrim($raw, '(');
            $members = [];
            foreach ($this->zsets[$arguments[0]] ?? [] as $member => $score) {
                if ($exclusive ? $score > $bound : $score >= $bound) {
                    $members[] = (string) $member;
                }
            }

            return $members;
        }

        return null;
    }

    public function indexLive(string $key): bool
    {
        return isset($this->expires[$key]) && $this->expires[$key] > $this->now;
    }

    /** @return list<string> */
    public function postKeys(string $prefix): array
    {
        $keys = [];
        foreach ($this->kv as $key => $entry) {
            if (str_starts_with($key, $prefix) && $entry[1] > $this->now) {
                $keys[] = $key;
            }
        }

        return $keys;
    }
}

class CacheTest extends TestCase
{
    private MemoryCache $cache;

    private DatabaseInterface $db;

    /** @var list<string> */
    private array $calls = [];

    private string $baseUrl;

    /** @var resource */
    private $server;

    private string $log;

    private string $config;

    private Quill $quill;

    protected function setUp(): void
    {
        $this->cache = new MemoryCache();
        $calls = &$this->calls;
        $this->db = new class ($calls) implements DatabaseInterface {
            public function __construct(private array &$calls)
            {
            }

            public function connect(array $config): void
            {
            }

            public function disconnect(): void
            {
            }

            public function query(string $query): array
            {
                $this->calls[] = $query;
                if (str_contains($query, 'empty')) {
                    return ['rows' => [], 'fields' => []];
                }

                return ['rows' => [['n' => 1]], 'fields' => [['name' => 'n', 'dataTypeID' => 23]]];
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
        $this->log = tempnam(sys_get_temp_dir(), 'quill-cache-log-');
        $this->config = tempnam(sys_get_temp_dir(), 'quill-cache-cfg-');
        file_put_contents($this->config, '{}');
        $ready = tempnam(sys_get_temp_dir(), 'quill-cache-ready-');
        $script = tempnam(sys_get_temp_dir(), 'quill-cache-srv-');
        file_put_contents($script, $this->serverScript());
        $this->server = proc_open(
            [PHP_BINARY, $script, $this->log, $this->config, $ready],
            [2 => ['file', $script . '.err', 'w']],
            $pipes,
        );
        $this->assertIsResource($this->server);
        $deadline = microtime(true) + 2;
        while (!is_file($ready) || trim((string) file_get_contents($ready)) === '') {
            if (microtime(true) > $deadline) {
                $this->fail('metadata server did not start: ' . (string) @file_get_contents($script . '.err'));
            }
            usleep(20_000);
        }
        $this->baseUrl = 'http://' . trim((string) file_get_contents($ready));
        $this->quill = $this->makeQuill($this->cache);
    }

    protected function tearDown(): void
    {
        if (is_resource($this->server)) {
            proc_terminate($this->server);
            proc_close($this->server);
        }
    }

    public function testReusesASqlResult(): void
    {
        $connection = $this->connection();
        $connection->query('select 1');
        $connection->query('select 1');
        $this->assertSame(['select 1'], $this->calls);
        $this->assertStringContainsString('"n"', $this->cache->kv['select 1'][0]);
    }

    public function testReusesAnEmptySqlResult(): void
    {
        $connection = $this->connection();
        $connection->query('select empty');
        $connection->query('select empty');
        $this->assertSame(['select empty'], $this->calls);
    }

    public function testOverwriteCacheRerunsSql(): void
    {
        $connection = $this->connection();
        $connection->query('select 1');
        $connection->query('select 1', true);
        $this->assertSame(['select 1', 'select 1'], $this->calls);
    }

    public function testReturnsSqlWhenTheCacheIsDown(): void
    {
        $this->cache->down = true;
        $result = $this->connection()->query('select 1');
        $this->assertSame(1, $result['rows'][0]['n']);
        $this->assertSame(['select 1'], $this->calls);
    }

    public function testReturnsSqlWhenTheStoredValueIsNotJson(): void
    {
        $this->cache->kv['select 1'] = ['not-json', 10_000];
        $result = $this->connection()->query('select 1');
        $this->assertSame(1, $result['rows'][0]['n']);
        $this->assertStringContainsString('"n"', $this->cache->kv['select 1'][0]);
    }

    public function testRunsSqlLiveWhenNoCacheIsConfigured(): void
    {
        $this->quill = $this->makeQuill(null);
        $connection = $this->connection();
        $connection->query('select 1');
        $connection->query('select 1');
        $this->assertSame(['select 1', 'select 1'], $this->calls);
    }

    public function testReusesAReportAndStillRecordsUsage(): void
    {
        $first = $this->report();
        $second = $this->report();
        $this->assertSame($first['queries'], $second['queries']);
        $this->assertSame(1, $this->posts('report'));
        $this->assertSame(2, $this->posts('record-usage'));
        $this->assertCount(1, $this->cache->postKeys('quill:post:report:'));
    }

    public function testRefetchesAReportWhenOverwriteCacheIsSet(): void
    {
        $this->bodies('/v1/sdk/report', [
            '{"queries":["one"],"metadata":{"ok":true}}',
            '{"queries":["two"],"metadata":{"ok":true}}',
        ]);
        $this->report();
        $refreshed = $this->report(['overwriteCache' => true]);
        $hit = $this->report();
        $this->assertSame(['two'], $refreshed['queries']);
        $this->assertSame(['two'], $hit['queries']);
        $this->assertSame(2, $this->posts('report'));
        $this->assertCount(1, $this->cache->postKeys('quill:post:report:'));
    }

    public function testTreatsADifferentReportIdAsADifferentEntry(): void
    {
        $this->report();
        $this->report(['reportId' => 'r2']);
        $this->assertSame(2, $this->posts('report'));
        $this->assertCount(2, $this->cache->postKeys('quill:post:report:'));
    }

    public function testDoesNotCacheDashboardOrChat(): void
    {
        foreach (['dashboard', 'chat'] as $path) {
            $this->posted($path, ['clientId' => 'c1']);
            $this->posted($path, ['clientId' => 'c1']);
            $this->assertSame(2, $this->posts($path));
        }
        $this->assertSame([], $this->cache->postKeys('quill:post:'));
    }

    public function testDoesNotCacheAnErrorBody(): void
    {
        $this->bodies('/v1/sdk/report', ['{"error":"nope"}']);
        $result = $this->report();
        $this->assertIsString($result['error']);
        $this->assertSame([], $this->cache->postKeys('quill:post:'));
    }

    public function testDoesNotCacheATransportFailure(): void
    {
        $this->failPath('/v1/sdk/report');
        try {
            $this->report();
            $this->fail('expected the transport failure');
        } catch (\Throwable) {
        }
        $this->assertSame([], $this->cache->postKeys('quill:post:'));
    }

    public function testRemovesACorruptMetadataValue(): void
    {
        $this->report();
        $key = $this->cache->postKeys('quill:post:report:')[0];
        $this->cache->kv[$key] = ['not-json', 10_000];
        $this->report();
        $this->assertSame(2, $this->posts('report'));
        $this->assertContains($key, $this->cache->deleted);
    }

    public function testPostsEveryMetadataReadWhenNoCacheIsConfigured(): void
    {
        $this->quill = $this->makeQuill(null);
        $this->report();
        $this->report();
        $this->assertSame(2, $this->posts('report'));
    }

    public function testIndexesAReportByReportAndDashboard(): void
    {
        $this->report();
        $this->assertArrayHasKey('quill:post-tags:v2:c1:report:r1', $this->cache->zsets);
        $this->assertArrayHasKey('quill:post-tags:v2:c1:dashboard:Main', $this->cache->zsets);
    }

    public function testIndexesDashboardItemIdAndIdAsReportTags(): void
    {
        $this->posted('report', ['clientId' => 'c1', 'dashboardItemId' => 'd1', 'id' => 'i1']);
        $this->assertArrayHasKey('quill:post-tags:v2:c1:report:d1', $this->cache->zsets);
        $this->assertArrayHasKey('quill:post-tags:v2:c1:report:i1', $this->cache->zsets);
    }

    public function testUsesNameAsADashboardTagOnlyWhenDashboardNameIsAbsent(): void
    {
        $this->posted('report', ['clientId' => 'c1', 'reportId' => 'r1', 'name' => 'FromName']);
        $this->assertArrayHasKey('quill:post-tags:v2:c1:dashboard:FromName', $this->cache->zsets);
        $this->posted('report', ['clientId' => 'c1', 'reportId' => 'r2', 'dashboardName' => 'Main', 'name' => 'Ignored']);
        $this->assertArrayHasKey('quill:post-tags:v2:c1:dashboard:Main', $this->cache->zsets);
        $this->assertArrayNotHasKey('quill:post-tags:v2:c1:dashboard:Ignored', $this->cache->zsets);
    }

    public function testDeletesEveryLiveValueAndTheIndex(): void
    {
        $this->report(['filter' => 'a']);
        $this->report(['filter' => 'b']);
        $this->posted('report', ['clientId' => 'c2', 'reportId' => 'r1']);
        $live = array_keys($this->cache->zsets['quill:post-tags:v2:c1:report:r1']);
        $other = array_keys($this->cache->zsets['quill:post-tags:v2:c2:report:r1']);
        $this->assertCount(2, $live);
        $this->posted('edit-dashboard', ['clientId' => 'c1', 'reportId' => 'r1']);
        foreach ($live as $key) {
            $this->assertArrayNotHasKey($key, $this->cache->kv);
        }
        $this->assertArrayNotHasKey('quill:post-tags:v2:c1:report:r1', $this->cache->zsets);
        $this->assertArrayHasKey($other[0], $this->cache->kv);
    }

    public function testDeletesALegacyTagSet(): void
    {
        $this->report();
        $legacy = 'quill:post-tags:c1:report:r1';
        $this->cache->sets[$legacy] = ['quill:post:report:legacy' => true];
        $this->cache->kv['quill:post:report:legacy'] = ['{}', 10_000];
        $this->posted('edit-dashboard', ['clientId' => 'c1', 'reportId' => 'r1']);
        $this->assertArrayNotHasKey('quill:post:report:legacy', $this->cache->kv);
        $this->assertArrayNotHasKey($legacy, $this->cache->sets);
    }

    public function testDropsTheReportCacheAfterAWriteIncludingAnErrorBody(): void
    {
        $this->report();
        $this->bodies('/v1/sdk/edit-dashboard', ['{"error":"nope"}']);
        $this->posted('edit-dashboard', ['clientId' => 'c1', 'reportId' => 'r1']);
        $this->report();
        $this->assertSame(2, $this->posts('report'));
    }

    public function testLeavesTheReportCacheWhenTheWriteFailsToConnect(): void
    {
        $this->report();
        $this->failPath('/v1/sdk/edit-dashboard');
        try {
            $this->posted('edit-dashboard', ['clientId' => 'c1', 'reportId' => 'r1']);
            $this->fail('expected the transport failure');
        } catch (\Throwable) {
        }
        $this->report();
        $this->assertSame(1, $this->posts('report'));
    }

    public function testDropsMetadataOnAWriteAndLeavesTheSqlCache(): void
    {
        $payload = ['clientId' => 'c1', 'reportId' => 'r1'];
        $this->posted('query-view', $payload);
        $this->connection()->query('select 1');
        $this->posted('query-view', $payload);
        $this->connection()->query('select 1');
        $this->assertSame(1, $this->posts('query-view'));
        $this->assertSame(['select 1'], $this->calls);
        $this->posted('edit-dashboard', ['clientId' => 'c1', 'reportId' => 'r1']);
        $this->posted('query-view', $payload);
        $this->connection()->query('select 1');
        $this->assertSame(2, $this->posts('query-view'));
        $this->assertSame(['select 1'], $this->calls);
    }

    public function testFetchesAValueAgainAfterItsTtl(): void
    {
        $this->quill = $this->makeQuill($this->cache, 5);
        $this->report();
        $this->cache->now = 6;
        $this->report();
        $this->assertSame(2, $this->posts('report'));
    }

    public function testDoesNotDeleteAnExpiredIndexMember(): void
    {
        $this->report();
        $zkey = 'quill:post-tags:v2:c1:report:r1';
        $this->cache->zsets[$zkey]['quill:post:report:stale'] = 1;
        $this->cache->kv['quill:post:report:stale'] = ['{}', 10_000];
        $live = array_values(array_filter(array_keys($this->cache->zsets[$zkey]), static fn (string $key): bool => $key !== 'quill:post:report:stale'));
        $this->posted('edit-dashboard', ['clientId' => 'c1', 'reportId' => 'r1']);
        $this->assertArrayHasKey('quill:post:report:stale', $this->cache->kv);
        $this->assertArrayNotHasKey($live[0], $this->cache->kv);
    }

    public function testIgnoresDraftSessionIdWhenItBuildsTheReportKey(): void
    {
        $this->report(['draftSessionId' => 's1']);
        $this->report(['draftSessionId' => 's2']);
        $this->assertSame(1, $this->posts('report'));
    }

    public function testCachesEnvironmentAndAWriteDropsIt(): void
    {
        $this->posted('environment', ['clientId' => 'c1']);
        $this->posted('environment', ['clientId' => 'c1']);
        $this->assertSame(1, $this->posts('environment'));
        $this->assertArrayHasKey('quill:post-tags:v2:c1:environment', $this->cache->zsets);
        $this->posted('edit-dashboard', ['clientId' => 'c1']);
        $this->posted('environment', ['clientId' => 'c1']);
        $this->assertSame(2, $this->posts('environment'));
    }

    public function testInvalidatesOnCreateAlert(): void
    {
        $this->report();
        $this->posted('create-alert', ['clientId' => 'c1', 'reportId' => 'r1']);
        $this->report();
        $this->assertSame(2, $this->posts('report'));
    }

    public function testCachesReportBuilderStateAndReportName(): void
    {
        $payload = ['clientId' => 'c1', 'reportId' => 'r1'];
        foreach (['report-builder-state', 'report-name'] as $path) {
            $this->posted($path, $payload);
            $this->posted($path, $payload);
            $this->assertSame(1, $this->posts($path));
        }
    }

    public function testRunsSqlAgainAfterItsTtl(): void
    {
        $this->quill = $this->makeQuill($this->cache, 5);
        $connection = $this->connection();
        $connection->query('select 1');
        $this->cache->now = 6;
        $connection->query('select 1');
        $this->assertSame(['select 1', 'select 1'], $this->calls);
    }

    public function testExpiresTheTagIndexAndPrunesMembersWhoseScoreHasPassed(): void
    {
        $this->quill = $this->makeQuill($this->cache, 5);
        $this->report();
        $zkey = 'quill:post-tags:v2:c1:report:r1';
        $score = array_values($this->cache->zsets[$zkey])[0];
        $wall = microtime(true);
        $this->assertGreaterThan($wall + 3, $score);
        $this->assertLessThanOrEqual($wall + 8, $score);
        $this->assertSame(5, $this->cache->expires[$zkey]);
        $this->assertTrue($this->cache->indexLive($zkey));
        $this->cache->zsets[$zkey]['quill:post:report:stale'] = 1;
        $this->report(['filter' => 'x']);
        $this->assertArrayNotHasKey('quill:post:report:stale', $this->cache->zsets[$zkey]);
        $this->cache->now = 6;
        $this->assertFalse($this->cache->indexLive($zkey));
    }

    public function testReusesEveryCacheableMetadataTask(): void
    {
        $payload = ['clientId' => 'c1', 'reportId' => 'r1'];
        foreach ([
            'environment', 'report', 'pivot-template', 'filter-options', 'query', 'query-view', 'test-view',
            'report-builder-query', 'report-builder-unique-values', 'report-builder-counts', 'report-builder-date-ranges',
            'report-builder-state', 'report-name', 'sqlify', 'astify', 'referenced-tables-map',
        ] as $task) {
            $before = $this->posts($task);
            $this->posted($task, $payload);
            $this->posted($task, $payload);
            $this->assertSame(1, $this->posts($task) - $before);
        }
    }

    public function testDropsTheReportCacheAfterEveryWriteTask(): void
    {
        foreach (['create', 'create-report', 'create-alert', 'delete', 'edit-dashboard', 'set-section-order', 'delete-dashboard', 'add-from-template'] as $task) {
            $this->cache->kv = [];
            $this->cache->zsets = [];
            $this->cache->sets = [];
            $before = $this->posts('report');
            $this->report();
            $this->posted($task, ['clientId' => 'c1', 'reportId' => 'r1']);
            $this->report();
            $this->assertSame(2, $this->posts('report') - $before);
        }
    }

    public function testIndexesNewDashboardNameAndAWriteDropsThatDashboard(): void
    {
        $this->posted('report', ['clientId' => 'c1', 'reportId' => 'r1', 'dashboardName' => 'Old', 'newDashboardName' => 'New']);
        $this->assertArrayHasKey('quill:post-tags:v2:c1:dashboard:Old', $this->cache->zsets);
        $this->assertArrayHasKey('quill:post-tags:v2:c1:dashboard:New', $this->cache->zsets);
        $this->cache->kv = [];
        $this->cache->zsets = [];
        $this->posted('report', ['clientId' => 'c1', 'reportId' => 'r1', 'dashboardName' => 'Renamed']);
        $this->posted('edit-dashboard', ['clientId' => 'c1', 'newDashboardName' => 'Renamed']);
        $this->posted('report', ['clientId' => 'c1', 'reportId' => 'r1', 'dashboardName' => 'Renamed']);
        $this->assertSame(3, $this->posts('report'));
    }

    private function connection(): CachedConnection
    {
        return (new ReflectionClass(Quill::class))->getProperty('targetConnection')->getValue($this->quill);
    }

    private function makeQuill(?MemoryCache $cache, int $ttl = 60): Quill
    {
        $connection = (new ReflectionClass(CachedConnection::class))->newInstanceWithoutConstructor();
        $this->set($connection, 'databaseType', 'postgresql');
        $this->set($connection, 'config', ['host' => '127.0.0.1']);
        $this->set($connection, 'origin', 'postgresql');
        $this->set($connection, 'ttl', $ttl);
        $this->set($connection, 'cache', $cache);
        $this->set($connection, 'closed', false);
        $this->set($connection, 'connection', $this->db);

        $quill = (new ReflectionClass(Quill::class))->newInstanceWithoutConstructor();
        $this->set($quill, 'targetConnection', $connection);
        $this->set($quill, 'baseUrl', $this->baseUrl);
        $this->set($quill, 'authorization', 'Bearer pk_test');
        $this->set($quill, 'privateKey', 'pk_test');
        $this->set($quill, 'connectionString', null);

        return $quill;
    }

    private function set(object $object, string $property, mixed $value): void
    {
        $reflection = new \ReflectionProperty($object, $property);
        $reflection->setValue($object, $value);
    }

    /** @param array<string, mixed> $extra */
    private function report(array $extra = []): array
    {
        return $this->posted('report', array_merge(['clientId' => 'c1', 'reportId' => 'r1', 'dashboardName' => 'Main'], $extra));
    }

    /** @param array<string, mixed> $payload */
    private function posted(string $path, array $payload): array
    {
        $method = new ReflectionMethod(Quill::class, 'postQuill');

        return $method->invoke($this->quill, $path, $payload, true);
    }

    private function posts(string $path): int
    {
        $lines = file_exists($this->log) ? file($this->log, FILE_IGNORE_NEW_LINES) : [];

        return count(array_filter($lines ?: [], static fn (string $line): bool => $line === '/v1/sdk/' . $path));
    }

    /** @param list<string> $bodies */
    private function bodies(string $path, array $bodies): void
    {
        $config = json_decode((string) file_get_contents($this->config), true) ?: [];
        $config['bodies'][$path] = $bodies;
        file_put_contents($this->config, json_encode($config));
    }

    private function failPath(string $path): void
    {
        $config = json_decode((string) file_get_contents($this->config), true) ?: [];
        $config['fail'][] = $path;
        file_put_contents($this->config, json_encode($config));
    }

    private function serverScript(): string
    {
        return <<<'PHP'
<?php
[$self, $log, $configPath, $ready] = $argv;
$server = stream_socket_server('tcp://127.0.0.1:0', $errno, $errstr);
if ($server === false) {
    fwrite(STDERR, $errstr);
    exit(1);
}
file_put_contents($ready, stream_socket_get_name($server, false));
while ($conn = @stream_socket_accept($server, 30)) {
    $request = '';
    while (!str_contains($request, "\r\n\r\n")) {
        $chunk = fread($conn, 8192);
        if ($chunk === false || $chunk === '') {
            break;
        }
        $request .= $chunk;
    }
    if (preg_match('/Content-Length:\s*(\d+)/i', $request, $match)) {
        $length = (int) $match[1];
        $parts = explode("\r\n\r\n", $request, 2);
        $have = strlen($parts[1] ?? '');
        while ($have < $length) {
            $chunk = fread($conn, $length - $have);
            if ($chunk === false || $chunk === '') {
                break;
            }
            $have += strlen($chunk);
        }
    }
    $path = '/';
    if (preg_match('/^\S+\s+(\S+)/', $request, $match)) {
        $path = explode('?', $match[1])[0];
    }
    file_put_contents($log, $path . "\n", FILE_APPEND);
    $config = json_decode((string) @file_get_contents($configPath), true) ?: [];
    if (in_array($path, $config['fail'] ?? [], true)) {
        fclose($conn);
        continue;
    }
    $body = '{"queries":["select 1"],"metadata":{"ok":true}}';
    if (!empty($config['bodies'][$path])) {
        $body = array_shift($config['bodies'][$path]);
        file_put_contents($configPath, json_encode($config));
    }
    $response = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: " . strlen($body) . "\r\n\r\n" . $body;
    fwrite($conn, $response);
    fclose($conn);
}
PHP;
    }
}
