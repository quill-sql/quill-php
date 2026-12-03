<?php

declare(strict_types=1);

namespace Quill\Http;

final readonly class HttpResponse
{
    public function __construct(
        public int $status,
        public string $body,
    ) {}

    public function ok(): bool
    {
        return $this->status >= 200 && $this->status < 300;
    }

    /**
     * The body decoded as JSON (associative), or null when it is not JSON.
     * Handles a gzip body curl did not inflate and a UTF-8 BOM.
     */
    public function json(): mixed
    {
        $raw = $this->body;
        if (str_starts_with($raw, "\x1f\x8b")) {
            $inflated = gzdecode($raw);
            if ($inflated !== false) {
                $raw = $inflated;
            }
        }
        if (str_starts_with($raw, "\xEF\xBB\xBF")) {
            $raw = substr($raw, 3);
        }
        $decoded = json_decode($raw, true);

        return json_last_error() === JSON_ERROR_NONE ? $decoded : null;
    }

    /** The first ~180 characters of the body on one line, for error messages. */
    public function snippet(): string
    {
        return trim((string) preg_replace('/\s+/', ' ', substr($this->body, 0, 180)));
    }
}
