<?php

declare(strict_types=1);

namespace Quill\Tests;

use PHPUnit\Framework\TestCase;
use Predis\Client as RedisClient;
use Quill\Database\CachedConnection;
use Quill\Database\DatabaseInterface;
use Quill\Database\MySQLDatabase;
use Quill\Quill;
use ReflectionClass;
use ReflectionProperty;

class MemoryLeaksTest extends TestCase
{
    public function test1QuillExposesCloseOrDestructForSnowflakeAndResourceCleanup(): void
    {
        $ref = new ReflectionClass(Quill::class);
        $hasPublicClose = $ref->hasMethod('close') && $ref->getMethod('close')->isPublic();
        $hasDestruct = $ref->hasMethod('__destruct');

        $this->assertTrue(
            $hasPublicClose || $hasDestruct,
            'Quill exposes neither a public close() method nor __destruct(), making SnowflakeDatabase::disconnect() unreachable (leaking CLIENT_SESSION_KEEP_ALIVE sessions)'
        );
    }

    public function test2CachedConnectionCloseDisconnectsRedisCacheAndClearsConnection(): void
    {
        $ref = new ReflectionClass(CachedConnection::class);
        $conn = $ref->newInstanceWithoutConstructor();
        $ref->getProperty('databaseType')->setValue($conn, 'postgresql');
        $ref->getProperty('config')->setValue($conn, ['host' => '127.0.0.1']);
        $ref->getProperty('origin')->setValue($conn, 'postgres');
        $ref->getProperty('ttl')->setValue($conn, 60);

        $disconnectedDb = 0;
        $fakeDb = new class ($disconnectedDb) implements DatabaseInterface {
            public function __construct(private int &$count) {}
            public function connect(array $config): void {}
            public function disconnect(): void { $this->count++; }
            public function query(string $sql): array { return ['rows' => [], 'fields' => []]; }
            public function getSchemas(): array { return []; }
            public function getTablesBySchema(array|string $schemaName): array { return []; }
            public function getColumnsByTable(string $schemaName, string $tableName): array { return []; }
            public function getForeignKeys(string $schemaName, string $tableName, string $primaryKey): array { return []; }
            public function getColumnInfoBySchema(string $schemaName, array $tables): array { return []; }
        };

        $redisDisconnected = 0;
        $fakeRedis = new class ($redisDisconnected) extends RedisClient {
            public function __construct(private int &$count) {}
            public function disconnect(): void { $this->count++; }
        };

        $connProp = new ReflectionProperty(CachedConnection::class, 'connection');
        $connProp->setValue($conn, $fakeDb);

        $cacheProp = new ReflectionProperty(CachedConnection::class, 'cache');
        $cacheProp->setValue($conn, $fakeRedis);

        $conn->close();

        $this->assertSame(1, $disconnectedDb);
        $this->assertSame(
            1,
            $redisDisconnected,
            'CachedConnection::close() never disconnects $this->cache (Predis\\Client)'
        );
        $this->assertNull(
            $connProp->getValue($conn),
            'CachedConnection::close() never nulls $this->connection after disconnect()'
        );
    }

    public function test3MySqlSupportsOptingOutOfPersistentConnections(): void
    {
        $defaultCfg = MySQLDatabase::connectConfig([
            'host' => '127.0.0.1',
            'user' => 'root',
            'password' => 'secret',
            'database' => 'app',
            'port' => 3306,
        ]);
        $this->assertSame('p:127.0.0.1', $defaultCfg['host']);

        $nonPersistentCfg = MySQLDatabase::connectConfig([
            'host' => '127.0.0.1',
            'user' => 'root',
            'password' => 'secret',
            'database' => 'app',
            'port' => 3306,
            'persistent' => false,
        ]);
        $this->assertSame('127.0.0.1', $nonPersistentCfg['host']);
    }

    public function test5RedisTagIndexDoesNotAccumulateExpiredKeysUnboundedly(): void
    {
        $now = 1_000_000;
        $kv = [];
        $sets = [];
        $zsets = [];

        $fakeRedis = new class ($now, $kv, $sets, $zsets) extends RedisClient {
            /** @var array<string, array{0: string, 1: int}> */
            public array $kv;
            /** @var array<string, array{0: array<string, true>, 1: int}> */
            public array $sets;
            /** @var array<string, array{0: array<string, float>, 1: int}> */
            public array $zsets;

            public function __construct(private int &$now, array &$kv, array &$sets, array &$zsets)
            {
                $this->kv = &$kv;
                $this->sets = &$sets;
                $this->zsets = &$zsets;
            }

            public function pipeline(...$arguments)
            {
                return new class ($this) {
                    public function __construct(private RedisClient $fake)
                    {
                    }

                    public function __call($commandID, $arguments)
                    {
                        return $this->fake->__call($commandID, $arguments);
                    }

                    public function execute(): array
                    {
                        return [];
                    }
                };
            }

            public function __call($commandID, $arguments)
            {
                $cmd = strtolower($commandID);
                if ($cmd === 'set') {
                    [$key, $val, $_ex, $ttl] = $arguments;
                    $this->kv[$key] = [$val, $this->now + (int) $ttl];
                    return 'OK';
                }
                if ($cmd === 'sadd') {
                    [$key, $members] = $arguments;
                    if (!isset($this->sets[$key]) || $this->sets[$key][1] <= $this->now) {
                        $this->sets[$key] = [[], PHP_INT_MAX];
                    }
                    foreach ((array) $members as $m) {
                        $this->sets[$key][0][$m] = true;
                    }
                    return 1;
                }
                if ($cmd === 'zadd') {
                    [$key, $map] = $arguments;
                    if (!isset($this->zsets[$key]) || $this->zsets[$key][1] <= $this->now) {
                        $this->zsets[$key] = [[], PHP_INT_MAX];
                    }
                    $realNow = time();
                    foreach ($map as $member => $score) {
                        $ttlDelta = (float) $score - $realNow;
                        $this->zsets[$key][0][$member] = $this->now + $ttlDelta;
                    }
                    return 1;
                }
                if ($cmd === 'zremrangebyscore') {
                    [$key] = $arguments;
                    if (!isset($this->zsets[$key]) || $this->zsets[$key][1] <= $this->now) {
                        return 0;
                    }
                    foreach ($this->zsets[$key][0] as $member => $score) {
                        if ($score <= $this->now) {
                            unset($this->zsets[$key][0][$member]);
                        }
                    }
                    return 1;
                }
                if ($cmd === 'zrange') {
                    [$key] = $arguments;
                    return isset($this->zsets[$key]) && $this->zsets[$key][1] > $this->now
                        ? array_keys($this->zsets[$key][0])
                        : [];
                }
                if ($cmd === 'expire') {
                    [$key, $ttl] = $arguments;
                    if (isset($this->sets[$key])) {
                        $this->sets[$key][1] = $this->now + (int) $ttl;
                    }
                    if (isset($this->zsets[$key])) {
                        $this->zsets[$key][1] = $this->now + (int) $ttl;
                    }
                    return 1;
                }
                return null;
            }
        };

        $ref = new ReflectionClass(CachedConnection::class);
        $conn = $ref->newInstanceWithoutConstructor();
        $ref->getProperty('databaseType')->setValue($conn, 'postgresql');
        $ref->getProperty('config')->setValue($conn, ['host' => '127.0.0.1']);
        $ref->getProperty('origin')->setValue($conn, 'postgres');
        $ref->getProperty('ttl')->setValue($conn, 60);
        $ref->getProperty('cache')->setValue($conn, $fakeRedis);

        for ($i = 0; $i < 100; $i++) {
            $key = "quill:post:report:hash_{$i}";
            $conn->setCachedValue($key, '{}');
            $conn->tagCachedValue($key, ['client1:report:r1']);
            $now += 30;
        }

        $liveKv = count(array_filter($kv, static fn (array $e): bool => $e[1] > $now));
        $tagMembers = count($sets['quill:post-tags:client1:report:r1'][0] ?? [])
            + count($zsets['quill:post-tags:v2:client1:report:r1'][0] ?? []);

        $this->assertLessThanOrEqual(2, $liveKv);
        $this->assertLessThanOrEqual(
            5,
            $tagMembers,
            "Only {$liveKv} cached entries remain live, but quill:post-tags accumulated {$tagMembers} stale keys"
        );
    }

    public function test6FailedRedisConnectClosesTheSocket(): void
    {
        $result = tempnam(sys_get_temp_dir(), 'quill-redis-');
        $this->assertNotFalse($result);
        $script = <<<'PY'
import socket, sys, time
path, = sys.argv[1:]
srv = socket.socket()
srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind(("127.0.0.1", 0))
srv.listen(1)
port = srv.getsockname()[1]
sys.stdout.write(str(port) + "\n")
sys.stdout.flush()
conn, _ = srv.accept()
try:
    conn.settimeout(2)
    # Client speaks first (PING). Answer with an error, then see if it hangs up.
    conn.recv(64)
    conn.sendall(b"-ERR no\r\n")
    try:
        data = conn.recv(64)
    except socket.timeout:
        open(path, "w").write("open")
    else:
        open(path, "w").write("closed" if data == b"" else "data:" + repr(data))
finally:
    conn.close()
    srv.close()
PY;
        $proc = proc_open(
            [PHP_BINARY === '' ? 'python3' : 'python3', '-c', $script, $result],
            [1 => ['pipe', 'w'], 2 => ['pipe', 'w']],
            $pipes
        );
        $this->assertIsResource($proc);
        $portLine = fgets($pipes[1]);
        $this->assertNotFalse($portLine, 'fake Redis did not print a port');
        $port = (int) trim($portLine);

        try {
            new CachedConnection('postgresql', ['host' => '127.0.0.1'], [
                'cacheType' => 'redis',
                'host' => '127.0.0.1',
                'port' => $port,
            ]);
        } catch (\Throwable $e) {
            // A missing driver or a refused cache must not leave the probe socket open.
        }

        $deadline = microtime(true) + 3;
        $outcome = false;
        while (microtime(true) < $deadline && $outcome === false) {
            $outcome = @file_get_contents($result);
            if ($outcome === false || $outcome === '') {
                $outcome = false;
                usleep(50_000);
            }
        }
        fclose($pipes[1]);
        fclose($pipes[2]);
        proc_close($proc);
        @unlink($result);

        $this->assertSame(
            'closed',
            $outcome,
            "failed Redis connect left the socket {$outcome}; getCache() returned without disconnect()"
        );
    }
}
