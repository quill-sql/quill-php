<?php

declare(strict_types=1);

namespace Quill\Tests;

use PHPUnit\Framework\TestCase;
use Quill\Exception\InvalidFilterException;
use Quill\Exception\QuillException;
use Quill\Models\DateOperator;
use Quill\Models\DateRange;
use Quill\Models\DateValue;
use Quill\Models\Filter;
use Quill\Models\FilterType;
use Quill\Models\NullOperator;
use Quill\Models\NumberOperator;
use Quill\Models\StringOperator;
use Quill\Models\TimeUnit;

final class FilterTest extends TestCase
{
    public function testToBaseFilterAddsFieldTypeLikeNodeConvertCustomFilter(): void
    {
        $filter = new Filter(FilterType::StringFilter, StringOperator::IsExactly, 'Chevron', 'merchant', 'transactions');

        $this->assertSame([
            'filterType' => 'string-filter',
            'fieldType' => 'string',
            'operator' => 'is exactly',
            'field' => 'merchant',
            'value' => 'Chevron',
            'table' => 'transactions',
        ], $filter->toBaseFilter()->toArray());
        $this->assertSame(json_encode($filter->toBaseFilter()), json_encode($filter));
    }

    public function testEveryFilterTypeImpliesItsFieldType(): void
    {
        $cases = [
            [FilterType::StringInFilter, StringOperator::Is, ['a', 'b'], 'string'],
            [FilterType::NumericFilter, NumberOperator::GreaterThan, 5, 'number'],
            [FilterType::NumericFilter, NumberOperator::GreaterThan, 5.5, 'number'],
            [FilterType::DateFilter, DateOperator::InTheLast, new DateValue(30, TimeUnit::Day), 'date'],
            [FilterType::DateCustomFilter, DateOperator::Custom, new DateRange('2024-01-01', '2024-02-01'), 'date'],
            [FilterType::DateComparisonFilter, DateOperator::LessThan, '2024-01-01', 'date'],
            [FilterType::NullFilter, NullOperator::IsNull, null, 'null'],
            [FilterType::BooleanFilter, NumberOperator::EqualTo, true, 'boolean'],
        ];
        foreach ($cases as [$type, $operator, $value, $fieldType]) {
            $base = new Filter($type, $operator, $value, 'f')->toBaseFilter();
            $this->assertSame($fieldType, $base->fieldType->value, $type->name);
            $this->assertSame($operator->value, $base->operator->value);
        }
    }

    public function testDateValueSerializesUnitAsText(): void
    {
        $filter = new Filter(FilterType::DateFilter, DateOperator::InTheLast, new DateValue(30, TimeUnit::Day), 'created_at');
        $this->assertSame('{"value":30,"unit":"day"}', json_encode($filter->toBaseFilter()->value));
    }

    public function testRejectsWrongValueType(): void
    {
        $this->expectException(InvalidFilterException::class);
        $this->expectExceptionMessage('Invalid value for NumericFilter, expected number');
        new Filter(FilterType::NumericFilter, NumberOperator::EqualTo, '5', 'amount')->toBaseFilter();
    }

    public function testRejectsOperatorFromAnotherFamilyUnlessValueMatches(): void
    {
        try {
            new Filter(FilterType::NumericFilter, StringOperator::Contains, 5, 'amount')->toBaseFilter();
            $this->fail('expected InvalidFilterException');
        } catch (InvalidFilterException $e) {
            $this->assertInstanceOf(QuillException::class, $e);
            $this->assertSame('Invalid operator for NumericFilter, expected NumberOperator, got contains', $e->getMessage());
        }
    }
}
