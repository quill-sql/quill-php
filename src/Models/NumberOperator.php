<?php

declare(strict_types=1);

namespace Quill\Models;

/** Operators for numeric-filter. */
enum NumberOperator: string
{
    case EqualTo = 'equal to';
    case NotEqualTo = 'not equal to';
    case GreaterThan = 'greater than';
    case LessThan = 'less than';
    case GreaterThanOrEqualTo = 'greater than or equal to';
    case LessThanOrEqualTo = 'less than or equal to';
}
