<?php

declare(strict_types=1);

namespace Quill\Models;

/** Column type a filter applies to; derived from the FilterType. */
enum FieldType: string
{
    case String = 'string';
    case Number = 'number';
    case Date = 'date';
    case Null = 'null';
    case Boolean = 'boolean';
}
