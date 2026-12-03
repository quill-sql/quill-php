<?php

declare(strict_types=1);

namespace Quill\Models;

/** Relative amount for date-filter, e.g. 30 days. */
final readonly class DateValue
{
    public function __construct(
        public int $value,
        public TimeUnit $unit,
    ) {}
}
