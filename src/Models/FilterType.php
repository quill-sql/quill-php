<?php

declare(strict_types=1);

namespace Quill\Models;

/** The kinds of SDK filter; each implies a FieldType and an operator enum. */
enum FilterType: string
{
    case StringFilter = 'string-filter';
    case DateFilter = 'date-filter';
    case DateCustomFilter = 'date-custom-filter';
    case DateComparisonFilter = 'date-comparison-filter';
    case NumericFilter = 'numeric-filter';
    case NullFilter = 'null-filter';
    case StringInFilter = 'string-in-filter';
    case BooleanFilter = 'boolean-filter';

    public function fieldType(): FieldType
    {
        return match ($this) {
            self::StringFilter, self::StringInFilter => FieldType::String,
            self::NumericFilter => FieldType::Number,
            self::DateFilter, self::DateCustomFilter, self::DateComparisonFilter => FieldType::Date,
            self::NullFilter => FieldType::Null,
            self::BooleanFilter => FieldType::Boolean,
        };
    }

    /** @return class-string<StringOperator|DateOperator|NumberOperator|NullOperator|BoolOperator> */
    public function operatorEnum(): string
    {
        return match ($this) {
            self::StringFilter, self::StringInFilter => StringOperator::class,
            self::NumericFilter => NumberOperator::class,
            self::DateFilter, self::DateCustomFilter, self::DateComparisonFilter => DateOperator::class,
            self::NullFilter => NullOperator::class,
            self::BooleanFilter => BoolOperator::class,
        };
    }
}
