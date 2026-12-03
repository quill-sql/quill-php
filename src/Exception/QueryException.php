<?php

declare(strict_types=1);

namespace Quill\Exception;

use RuntimeException;
use Throwable;

/** The database (or its REST API) rejected a statement. */
class QueryException extends RuntimeException implements QuillException
{
    /** @param array<string, mixed> $fields what the engine reported, under ErrorReporter's field names */
    public function __construct(string $message = '', int $code = 0, ?Throwable $previous = null, public readonly array $fields = [])
    {
        parent::__construct($message, $code, $previous);
    }
}
