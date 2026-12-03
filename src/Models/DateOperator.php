<?php

declare(strict_types=1);

namespace Quill\Models;

/** Operators for the date filters. */
enum DateOperator: string
{
    case Custom = 'custom';
    case InTheLast = 'in the last';
    case InThePrevious = 'in the previous';
    case InTheCurrent = 'in the current';
    case EqualTo = 'equal to';
    case NotEqualTo = 'not equal to';
    case GreaterThan = 'greater than';
    case LessThan = 'less than';
    case GreaterThanOrEqualTo = 'greater than or equal to';
    case LessThanOrEqualTo = 'less than or equal to';
}
