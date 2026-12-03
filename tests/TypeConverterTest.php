<?php

declare(strict_types=1);

namespace Quill\Tests;

use PHPUnit\Framework\TestCase;
use Quill\Helpers\TypeConverter;
use stdClass;

final class TypeConverterTest extends TestCase
{
    /** The assoc fast path must encode exactly like the stdClass path it replaces. */
    public function testTryDecodeJsonMatchesObjectWalk(): void
    {
        $cases = [
            '{"a":1,"b":"x","c":[1,2,3]}',
            '{"a":5.0,"b":2.50,"c":[1.0,2.25],"d":{"e":1E2,"f":1e-2}}',
            '{"empty":{}}',
            '{"empty":{ }}',
            "{\"empty\":{\n}}",
            '{}',
            '[]',
            '[{},{"a":{}}]',
            '"string"',
            '5.0',
            '5',
            'null',
            'true',
            '{"n":9007199254740993.0}',
            '{"nested":{"deep":{"x":[{"y":[]}]}}}',
        ];
        foreach ($cases as $json) {
            $ok = false;
            $fast = TypeConverter::tryDecodeJson($json, $ok);
            $this->assertTrue($ok, $json);
            $this->assertSame(json_encode(TypeConverter::jsonValue(json_decode($json))), json_encode($fast), $json);
        }
    }

    public function testTryDecodeJsonKeepsEmptyObjectsAndRenumbersFloats(): void
    {
        $ok = false;
        $decoded = TypeConverter::tryDecodeJson('{"a":5.0,"b":{},"c":[1e2]}', $ok);
        $this->assertTrue($ok);
        $this->assertSame(5, $decoded['a']);
        $this->assertInstanceOf(stdClass::class, $decoded['b']);
        $this->assertSame(100, $decoded['c'][0]);
        $this->assertSame('{"a":5,"b":{},"c":[100]}', json_encode($decoded));
    }

    public function testTryDecodeJsonLiteralNullIsOk(): void
    {
        $ok = false;
        $this->assertNull(TypeConverter::tryDecodeJson('null', $ok));
        $this->assertTrue($ok);
    }

    public function testTryDecodeJsonRejectsNonJson(): void
    {
        $ok = true;
        $this->assertNull(TypeConverter::tryDecodeJson('{not json', $ok));
        $this->assertFalse($ok);
        $ok = true;
        $this->assertNull(TypeConverter::tryDecodeJson('', $ok));
        $this->assertFalse($ok);
    }
}
