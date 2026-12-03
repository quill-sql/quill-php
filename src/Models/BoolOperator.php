<?php

declare(strict_types=1);

namespace Quill\Models;

/** Operators for boolean-filter. */
enum BoolOperator: string
{
    case EqualTo = 'equal to';
    case NotEqualTo = 'not equal to';
}
