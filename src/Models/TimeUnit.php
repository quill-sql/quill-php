<?php

declare(strict_types=1);

namespace Quill\Models;

/** Unit for a relative DateValue. */
enum TimeUnit: string
{
    case Year = 'year';
    case Quarter = 'quarter';
    case Month = 'month';
    case Week = 'week';
    case Day = 'day';
    case Hour = 'hour';
}
