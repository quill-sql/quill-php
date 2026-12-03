<?php

declare(strict_types=1);

namespace Quill\Database;

use Predis\Client as RedisClient;
use Quill\Exception\ConfigurationException;
use Quill\Exception\ConnectionException;
use Quill\Helpers\ErrorReporter;
use Throwable;

class CachedConnection
{
    /** The TTL for new cache entries (default: 24h) */
    public const DEFAULT_CACHE_TTL = 24 * 60 * 60;
    /** How long to wait for the initial Redis connection before running without a cache. */
    public const REDIS_CONNECT_TIMEOUT = 5;

    /** The database, connected on first use. A failed connect is reported, and the next use tries again. */
    public DatabaseInterface $pool {
        get {
            if ($this->closed) {
                throw new ConnectionException('Connection is closed');
            }
            try {
                return $this->connection ??= ConnectionFactory::createConnection($this->databaseType, $this->config);
            } catch (Throwable $e) {
                throw ErrorReporter::request($this->origin, 'connect', $e);
            }
        }
    }

    private ?DatabaseInterface $connection = null;

    private bool $closed = false;

    private readonly string $origin;

    public readonly int $ttl;

    public readonly ?RedisClient $cache;

    /** @var array<int, mixed>|null */
    public ?array $tenantIds = null;

    public function __construct(public readonly string $databaseType, private readonly array $config, ?array $cacheConfig = null)
    {
        $this->origin = ErrorReporter::originOf($databaseType);
        if ($this->origin === 'sdk') {
            throw new ConfigurationException("Unsupported database type: {$databaseType}");
        }
        $this->ttl = (int) ($cacheConfig['ttl'] ?? self::DEFAULT_CACHE_TTL);
        $this->cache = $this->getCache($cacheConfig ?? []);
    }

    public function query(string $text, bool $overwriteCache = false): array
    {
        if ($this->closed) {
            throw new ConnectionException('Connection is closed');
        }
        if (!$this->cache instanceof RedisClient) {
            return $this->run($text);
        }
        // Node keys query results by the SQL text alone.
        $key = $text;
        if (!$overwriteCache) {
            $cached = $this->getCachedValue($key);
            if ($cached !== null) {
                $parsed = json_decode($cached, true);
                if (is_array($parsed)) {
                    return $parsed;
                }
                // corrupted entry; drop it and fall through to the database
                $this->deleteCachedValue($key);
            }
        }
        $newResult = $this->run($text);
        $encoded = json_encode($newResult);
        if ($encoded !== false) {
            // A cache write failure must never fail the query.
            $this->setCachedValue($key, $encoded);
        }
        return $newResult;
    }

    /** Runs a statement on the database. A failure is reported under the engine. */
    private function run(string $text): array
    {
        try {
            return $this->pool->query($text);
        } catch (Throwable $e) {
            throw ErrorReporter::request($this->origin, 'query', $e);
        }
    }

    /** Returns null on a miss *or* when Redis is unavailable; the cache must never fail a query. */
    public function getCachedValue(string $key): ?string
    {
        if ($this->closed || !$this->cache instanceof RedisClient) {
            return null;
        }
        try {
            $value = $this->cache->get($key);
            return $value === null || $value === '' ? null : (string) $value;
        } catch (Throwable $e) {
            ErrorReporter::background('cache', 'redis:get', $e);
            return null;
        }
    }

    /** Writes with the configured TTL and logs (rather than throws) failures. */
    public function setCachedValue(string $key, string $value): void
    {
        if ($this->closed || !$this->cache instanceof RedisClient) {
            return;
        }
        try {
            $this->cache->set($key, $value, 'EX', $this->ttl);
        } catch (Throwable $e) {
            ErrorReporter::background('cache', 'redis:set', $e);
        }
    }

    public function deleteCachedValue(string $key): void
    {
        if ($this->closed || !$this->cache instanceof RedisClient) {
            return;
        }
        try {
            $this->cache->del([$key]);
        } catch (Throwable $e) {
            ErrorReporter::background('cache', 'redis:delete', $e);
        }
    }

    /** Legacy Redis set holding cache keys under $tag (still cleared on invalidation). */
    private function tagIndexKey(string $tag): string
    {
        return 'quill:post-tags:' . $tag;
    }

    /** Expiry-scored Redis ZSET holding cache keys recorded under $tag. */
    private function tagZSetKey(string $tag): string
    {
        return 'quill:post-tags:v2:' . $tag;
    }

    /**
     * Indexes $key under each tag with its expiry timestamp so expired members are pruned
     * on cache misses instead of growing unboundedly in Redis.
     *
     * @param string[] $tags
     */
    public function tagCachedValue(string $key, array $tags): void
    {
        if ($this->closed || !$this->cache instanceof RedisClient || $tags === []) {
            return;
        }
        try {
            $now = time();
            foreach ($tags as $tag) {
                $zKey = $this->tagZSetKey($tag);
                $pipe = $this->cache->pipeline();
                $pipe->zadd($zKey, [$key => $now + $this->ttl]);
                $pipe->zremrangebyscore($zKey, '-inf', (string) $now);
                $pipe->expire($zKey, $this->ttl);
                $pipe->execute();
            }
        } catch (Throwable $e) {
            ErrorReporter::background('cache', 'redis:tag', $e);
        }
    }

    /**
     * Deletes every cached value indexed under any of $tags, then the indexes themselves.
     *
     * @param string[] $tags
     */
    public function invalidateCachedTags(array $tags): void
    {
        if ($this->closed || !$this->cache instanceof RedisClient || $tags === []) {
            return;
        }
        try {
            $now = time();
            foreach ($tags as $tag) {
                $zKey = $this->tagZSetKey($tag);
                $members = $this->cache->zrangebyscore($zKey, '(' . $now, '+inf');
                if (!empty($members)) {
                    $this->cache->del(array_merge($members, [$zKey]));
                }

                $legacyKey = $this->tagIndexKey($tag);
                $keys = $this->cache->smembers($legacyKey);
                if (!empty($keys)) {
                    $this->cache->del(array_merge($keys, [$legacyKey]));
                }
            }
        } catch (Throwable $e) {
            ErrorReporter::background('cache', 'redis:invalidate', $e);
        }
    }

    /**
     * Configures and returns a Redis client, or null when no cache is configured or Redis is
     * unreachable (a bad host/port/password degrades to "no cache", node/python parity).
     * Accepts node-style keys: cacheType ("redis"|"rediss"), host, port, username, password, ttl.
     */
    private function getCache(array $config): ?RedisClient
    {
        $cacheType = $config['cacheType'] ?? $config['cache_type'] ?? null;
        if ($cacheType !== 'redis' && $cacheType !== 'rediss') {
            return null;
        }
        $host = (string) ($config['host'] ?? '');
        $port = (int) ($config['port'] ?? 6379);
        $client = null;
        try {
            if (str_contains($host, '://')) {
                $parameters = $host;
            } else {
                $parameters = [
                    'scheme' => $cacheType === 'rediss' ? 'tls' : 'tcp',
                    'host' => $host,
                    'port' => $port,
                    'timeout' => self::REDIS_CONNECT_TIMEOUT,
                    'read_write_timeout' => self::REDIS_CONNECT_TIMEOUT,
                ];
                // Only send AUTH when credentials were actually supplied.
                if (!empty($config['username'])) {
                    $parameters['username'] = $config['username'];
                }
                if (!empty($config['password'])) {
                    $parameters['password'] = $config['password'];
                }
            }
            $client = new RedisClient($parameters);
            $client->ping();
            return $client;
        } catch (Throwable $e) {
            if ($client instanceof RedisClient) {
                try {
                    $client->disconnect();
                } catch (Throwable) {
                }
            }
            ErrorReporter::background('cache', 'redis:connect', $e);
            return null;
        }
    }

    public function close(): void
    {
        if ($this->closed) {
            return;
        }
        $this->closed = true;
        $connection = $this->connection;
        $this->connection = null;
        try {
            $connection?->disconnect();
        } catch (Throwable $e) {
            ErrorReporter::background($this->origin, 'disconnect', $e);
        }
        try {
            $this->cache?->disconnect();
        } catch (Throwable $e) {
            ErrorReporter::background('cache', 'redis:disconnect', $e);
        }
    }
}
