<?php

declare(strict_types=1);

namespace Quill\Models;

use JsonSerializable;

/** The validated filter shape posted to the metadata server as `sdkFilters`. */
final readonly class BaseFilter implements JsonSerializable
{
    public function __construct(
        public FilterType $filterType,
        public FieldType $fieldType,
        public StringOperator|DateOperator|NumberOperator|NullOperator|BoolOperator $operator,
        public string $field,
        public bool|int|float|string|array|DateRange|DateValue|null $value,
        public ?string $table = null,
    ) {}

    /** @return array{filterType: string, fieldType: string, operator: string, field: string, value: mixed, table: string|null} */
    public function toArray(): array
    {
        return [
            'filterType' => $this->filterType->value,
            'fieldType' => $this->fieldType->value,
            'operator' => $this->operator->value,
            'field' => $this->field,
            'value' => $this->value,
            'table' => $this->table,
        ];
    }

    public function jsonSerialize(): array
    {
        return $this->toArray();
    }
}
