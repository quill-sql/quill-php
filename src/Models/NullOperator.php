<?php

declare(strict_types=1);

namespace Quill\Models;

/** Operators for null-filter. */
enum NullOperator: string
{
    case IsNotNull = 'is not null';
    case IsNull = 'is null';
}
