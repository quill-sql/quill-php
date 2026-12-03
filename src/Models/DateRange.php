<?php

declare(strict_types=1);

namespace Quill\Models;

/** Absolute range for date-custom-filter. */
final readonly class DateRange
{
    public function __construct(
        public string $startDate,
        public string $endDate,
    ) {}
}
