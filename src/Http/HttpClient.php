<?php

declare(strict_types=1);

namespace Quill\Http;

use Quill\Exception\HttpException;
use RuntimeException;

/**
 * The one curl wrapper behind every HTTP call the SDK makes (metadata server,
 * Snowflake, Databricks, ClickHouse). Transport failures throw; HTTP error
 * statuses are returned so callers can read the body for the server's message.
 */
final class HttpClient
{
    /**
     * @param array<string, string> $headers name => value
     *
     * @throws RuntimeException on a transport-level failure (DNS, TLS, timeout, ...)
     */
    public static function request(
        string $method,
        string $url,
        array $headers = [],
        ?string $body = null,
        int $timeout = 120,
        int $connectTimeout = 30,
        bool $followRedirects = false,
    ): HttpResponse {
        if (! function_exists('curl_init')) {
            throw new HttpException('The curl extension is required');
        }
        $handle = curl_init($url);
        if ($handle === false) {
            throw new HttpException('curl_init failed');
        }
        $lines = [];
        foreach ($headers as $name => $value) {
            $lines[] = $name . ': ' . $value;
        }
        $options = [
            CURLOPT_CUSTOMREQUEST => $method,
            CURLOPT_RETURNTRANSFER => true,
            CURLOPT_HTTPHEADER => $lines,
            CURLOPT_ENCODING => '',
            CURLOPT_CONNECTTIMEOUT => $connectTimeout,
            CURLOPT_TIMEOUT => $timeout,
        ];
        if ($followRedirects) {
            $options[CURLOPT_FOLLOWLOCATION] = true;
            $options[CURLOPT_MAXREDIRS] = 3;
        }
        if ($body !== null && $method !== 'GET') {
            $options[CURLOPT_POSTFIELDS] = $body;
        }
        curl_setopt_array($handle, $options);
        $raw = curl_exec($handle);
        if ($raw === false) {
            // The code is curl's error number: no response arrived.
            throw new HttpException(curl_error($handle) ?: 'curl request failed', curl_errno($handle));
        }

        return new HttpResponse(curl_getinfo($handle, CURLINFO_HTTP_CODE), (string) $raw);
    }

    /**
     * POST (or $method) a JSON body and return the JSON response.
     *
     * @param array<string, string> $headers
     */
    public static function json(string $method, string $url, mixed $body, array $headers = [], int $timeout = 120, bool $followRedirects = false): HttpResponse
    {
        $encoded = json_encode($body);
        if ($encoded === false) {
            throw new HttpException('Request body could not be encoded as JSON');
        }

        return self::request($method, $url, $headers + ['Content-Type' => 'application/json', 'Accept' => 'application/json'], $encoded, $timeout, followRedirects: $followRedirects);
    }
}
