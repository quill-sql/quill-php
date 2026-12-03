<?php

declare(strict_types=1);

namespace Quill\Models;

use JsonSerializable;
use Quill\Exception\InvalidFilterException;

/**
 * A filter the integrator attaches to a query. Mirrors the Node SDK's Filter;
 * `toBaseFilter()` is Node's convertCustomFilter, validating value and operator
 * for the FilterType and adding the implied fieldType.
 */
final readonly class Filter implements JsonSerializable
{
    public function __construct(
        public FilterType $filterType,
        public StringOperator|DateOperator|NumberOperator|NullOperator|BoolOperator $operator,
        public bool|int|float|string|array|DateRange|DateValue|null $value,
        public string $field,
        public ?string $table = null,
    ) {}

    /** @throws InvalidFilterException */
    public function toBaseFilter(): BaseFilter
    {
        $this->assertValue();
        $operatorEnum = $this->filterType->operatorEnum();
        if (! $this->operator instanceof $operatorEnum && $operatorEnum::tryFrom($this->operator->value) === null) {
            throw new InvalidFilterException(sprintf(
                'Invalid operator for %s, expected %s, got %s',
                $this->filterType->name,
                substr($operatorEnum, strrpos($operatorEnum, '\\') + 1),
                $this->operator->value,
            ));
        }

        return new BaseFilter($this->filterType, $this->filterType->fieldType(), $this->operator, $this->field, $this->value, $this->table);
    }

    public function jsonSerialize(): array
    {
        return $this->toBaseFilter()->jsonSerialize();
    }

    private function assertValue(): void
    {
        [$ok, $expected] = match ($this->filterType) {
            FilterType::StringFilter, FilterType::DateComparisonFilter => [is_string($this->value), 'string'],
            FilterType::StringInFilter => [is_array($this->value), 'string[]'],
            FilterType::NumericFilter => [is_int($this->value) || is_float($this->value), 'number'],
            FilterType::NullFilter => [$this->value === null, 'null'],
            FilterType::BooleanFilter => [is_bool($this->value), 'boolean'],
            FilterType::DateFilter => [$this->value instanceof DateValue, 'DateValue'],
            FilterType::DateCustomFilter => [$this->value instanceof DateRange, 'DateRange'],
        };
        if (! $ok) {
            throw new InvalidFilterException(sprintf('Invalid value for %s, expected %s', $this->filterType->name, $expected));
        }
    }
}
