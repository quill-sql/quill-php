<?php

declare(strict_types=1);

namespace Quill\Exception;

use Throwable;

/** A ClickHouse `Code: N. DB::Exception: ... (TYPE)` error, with its code and type extracted. */
final class ClickHouseException extends QueryException
{
    public function __construct(string $message, public readonly string $clickHouseCode, public readonly string $clickHouseType, ?Throwable $previous = null)
    {
        parent::__construct($message, 0, $previous, ['code' => $clickHouseCode, 'type' => $clickHouseType]);
    }
}
