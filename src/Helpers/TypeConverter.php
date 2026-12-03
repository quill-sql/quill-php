<?php

declare(strict_types=1);

namespace Quill\Helpers;

use JsonException;
use Quill\Exception\ConfigurationException;
use stdClass;

/**
 * Postgres OID <-> typname lookups plus the JS-shaped value helpers every
 * adapter uses to render rows the way Node's JSON.stringify would.
 */
final class TypeConverter
{
    private const int MAX_SAFE_INTEGER = 9007199254740991;

    /** @var array<int, string>|null oid => typname */
    private static ?array $nameByOid = null;

    /** @var array<string, int>|null typname => oid */
    private static ?array $oidByName = null;

    public static function postgresTypeNameToOID(string $typname): int
    {
        self::loadPgTypes();

        return self::$oidByName[$typname] ?? 0;
    }

    /** typname for an OID (or a typname passed straight through); unknown values are "varchar". */
    public static function convertTypeToPostgres(int|string $dataTypeId): string
    {
        self::loadPgTypes();
        if (is_string($dataTypeId) && ! is_numeric($dataTypeId)) {
            return isset(self::$oidByName[$dataTypeId]) ? $dataTypeId : 'varchar';
        }

        return self::$nameByOid[(int) $dataTypeId] ?? 'varchar';
    }

    /** Hex text → bytes; anything that is not even-length hex is returned unchanged. */
    public static function hexToBytes(string $value): string
    {
        if ($value === '' || strlen($value) % 2 !== 0 || ! ctype_xdigit($value)) {
            return $value;
        }

        return hex2bin($value) ?: $value;
    }

    /** Strict base64 text → bytes; anything that does not round-trip is returned unchanged. */
    public static function base64ToBytes(string $value): string
    {
        if ($value === '' || strlen($value) % 4 !== 0) {
            return $value;
        }
        $decoded = base64_decode($value, true);

        return $decoded !== false && base64_encode($decoded) === $value ? $decoded : $value;
    }

    /** Node Buffer JSON: {"type":"Buffer","data":[...]} with unsigned bytes. */
    public static function nodeBuffer(string $bytes): array
    {
        return ['type' => 'Buffer', 'data' => $bytes === '' ? [] : array_values(unpack('C*', $bytes))];
    }

    /**
     * JS number: integral values inside Number.MAX_SAFE_INTEGER become PHP ints
     * so json_encode emits `20` rather than `20.0`. Non-numeric text passes through.
     */
    public static function jsNumber(int|float|string $value): int|float|string
    {
        if (is_string($value)) {
            if (! is_numeric($value)) {
                return $value;
            }
            $value += 0;
        }
        if (is_int($value)) {
            return $value;
        }
        if (is_finite($value) && floor($value) === $value && abs($value) < self::MAX_SAFE_INTEGER) {
            return (int) $value;
        }

        return $value;
    }

    /**
     * json_decode that keeps an empty object as stdClass so json_encode emits `{}`.
     * Nested numbers are JS numbers. $ok is false when $json is not JSON.
     */
    public static function tryDecodeJson(string $json, bool &$ok): mixed
    {
        // Only an empty object needs the stdClass round trip; everything else decodes straight to arrays.
        $assoc = preg_match('/\{\s*\}/', $json) !== 1;
        try {
            $decoded = json_decode($json, $assoc, 512, JSON_THROW_ON_ERROR);
        } catch (JsonException) {
            $ok = false;

            return null;
        }
        $ok = true;
        if (! $assoc) {
            return self::jsonValue($decoded);
        }
        if (! is_array($decoded)) {
            return is_float($decoded) ? self::jsNumber($decoded) : $decoded;
        }

        // A JSON float needs a digit followed by '.', 'e' or 'E'; without one there is nothing to renumber.
        return preg_match('/\d[.eE]/', $json) === 1 ? self::jsNumbers($decoded) : $decoded;
    }

    /** Recursively convert a json_decode(false) tree to arrays, keeping empty objects and JS numbers. */
    public static function jsonValue(mixed $value): mixed
    {
        if ($value instanceof stdClass) {
            $out = array_map(self::jsonValue(...), get_object_vars($value));

            return $out === [] ? new stdClass() : $out;
        }
        if (is_array($value)) {
            return array_map(self::jsonValue(...), $value);
        }
        if (is_int($value) || is_float($value)) {
            return self::jsNumber($value);
        }

        return $value;
    }

    /** Floats in a decoded array tree made JS numbers, in place. */
    private static function jsNumbers(array $tree): array
    {
        foreach ($tree as $key => $value) {
            if (is_float($value)) {
                $tree[$key] = self::jsNumber($value);
            } elseif (is_array($value)) {
                $tree[$key] = self::jsNumbers($value);
            }
        }

        return $tree;
    }

    private static function loadPgTypes(): void
    {
        if (self::$nameByOid !== null) {
            return;
        }
        $path = __DIR__ . '/../pgtypes.json';
        $json = @file_get_contents($path);
        if ($json === false) {
            throw new ConfigurationException('pgtypes.json could not be read.');
        }
        try {
            $types = json_decode($json, true, 512, JSON_THROW_ON_ERROR);
        } catch (JsonException $e) {
            throw new ConfigurationException('Error decoding pgtypes.json: ' . $e->getMessage(), 0, $e);
        }
        self::$nameByOid = [];
        self::$oidByName = [];
        foreach ($types as $type) {
            $oid = (int) $type['oid'];
            $name = (string) $type['typname'];
            // first entry wins, matching the original linear scans
            self::$nameByOid[$oid] ??= $name;
            self::$oidByName[$name] ??= $oid;
        }
    }
}
