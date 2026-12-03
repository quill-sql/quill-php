<?php

declare(strict_types=1);

namespace Quill\Exception;

use RuntimeException;

/** This call failed. The message is the full string; `publicMessage` is the one that goes on `error`. */
final class QuillRequestError extends RuntimeException implements QuillException
{
    public function __construct(
        public readonly string $origin,
        string $message,
        /** What the failure means, without its fields; safe to send to a browser. */
        public readonly string $publicMessage,
        /** True when the peer could not be reached, so it never answered. */
        public readonly bool $unreachable,
    ) {
        parent::__construct($message);
    }
}
