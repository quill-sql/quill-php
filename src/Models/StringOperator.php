<?php

declare(strict_types=1);

namespace Quill\Models;

/** Operators for string-filter and string-in-filter. */
enum StringOperator: string
{
    case IsExactly = 'is exactly';
    case IsNotExactly = 'is not exactly';
    case Contains = 'contains';
    case Is = 'is';
    case IsNot = 'is not';
}
