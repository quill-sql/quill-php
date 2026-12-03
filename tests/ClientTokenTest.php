<?php

declare(strict_types=1);

namespace Quill\Tests;

use Closure;
use PHPUnit\Framework\TestCase;
use Quill\Exception\QuillRequestError;
use Quill\Quill;
use ReflectionClass;

/**
 * generateClientToken: local validation only. HttpClient is a static curl
 * wrapper, so the request shape and server-error handling are covered by the
 * spree integration suite rather than here.
 */
class ClientTokenTest extends TestCase
{
    protected function setUp(): void
    {
        $this->expectErrorLog();
    }

    private const CLIENT_ID = 'aaaaaaaaaaaaaaaaaaaaaaaa';
    private const ACME = [['tenantField' => 'org_id', 'tenantIds' => ['acme']]];

    /**
     * Build a Quill without opening a database connection; only the fields
     * generateClientToken reads are set. The base URL is unroutable so an
     * unexpected request fails fast instead of reaching a real server.
     */
    private function quill(): Quill
    {
        $quill = (new ReflectionClass(Quill::class))->newInstanceWithoutConstructor();
        Closure::bind(function (Quill $quill): void {
            $quill->baseUrl = 'http://127.0.0.1:9';
            $quill->privateKey = 'pk_test';
            $quill->authorization = 'Bearer pk_test';
        }, null, Quill::class)($quill);

        return $quill;
    }

    public function testRejectsANonFutureExpirationWithoutARequest(): void
    {
        $past = (int) (microtime(true) * 1000) - 1000;
        foreach ([0, $past] as $expiration) {
            try {
                $this->quill()->generateClientToken(self::CLIENT_ID, self::ACME, $expiration);
                $this->fail("expected {$expiration} to be rejected");
            } catch (QuillRequestError $e) {
                $this->assertSame('sdk: expiration must be a future millisecond timestamp', $e->getMessage());
            }
        }
    }

    public function testRejectsEmptyTenantsWithoutARequest(): void
    {
        $future = (int) (microtime(true) * 1000) + 60_000;
        $this->expectException(QuillRequestError::class);
        $this->expectExceptionMessage('sdk: tenants must be a non-empty list of { tenantField, tenantIds }');

        $this->quill()->generateClientToken(self::CLIENT_ID, [], $future);
    }

    public function testRejectsEmptyFlagsWithoutARequest(): void
    {
        $future = (int) (microtime(true) * 1000) + 60_000;
        $this->expectException(QuillRequestError::class);
        $this->expectExceptionMessage('sdk: flags must be a non-empty list when given');

        $this->quill()->generateClientToken(self::CLIENT_ID, self::ACME, $future, []);
    }
}
