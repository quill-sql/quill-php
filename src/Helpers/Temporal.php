<?php

declare(strict_types=1);

namespace Quill\Helpers;

use DateTimeImmutable;
use DateTimeInterface;
use DateTimeZone;
use Exception;

/**
 * Date/time text in the shape JavaScript's `Date#toISOString()` produces
 * (`YYYY-MM-DDTHH:MM:SS.mmmZ`). DateTimeZone objects are cached: they are the
 * expensive part of a conversion and only a handful of zones are ever used.
 */
final class Temporal
{
    /**
     * `YYYY-MM-DD[( |T)HH:MM:SS[.fff][Z|±HH:MM]]`. Groups: 1-3 date, 4-6 clock,
     * 7 fraction, 8 zone. A leading `-` and 5+ digit years are allowed for MSSQL.
     */
    public const string DATETIME_TEXT = '/^(-?\d{4,})-(\d{2})-(\d{2})(?:[T ](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?)?(?: ?(Z|[+-]\d{2}:?\d{2}))?$/i';

    public const string TIME_TEXT = '/^(\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?$/';

    /** @var array<string, DateTimeZone> */
    private static array $zones = [];

    private static ?string $localZoneKey = null;

    private static ?DateTimeZone $localZone = null;

    /**
     * zone|'YYYY-MM-DD HH' → that wall-clock hour's UTC 'YYYY-MM-DDTHH' prefix. false: not a
     * valid date/hour. null: the offset is not a whole hour or changes inside the hour (Lord Howe),
     * so the DateTimeImmutable path must decide. Offsets only move at DST transitions, which is
     * what makes the prefix the right unit to memoise.
     *
     * @var array<string, string|false|null>
     */
    private static array $hourPrefixes = [];

    /** zone|epochHour → UTC offset in seconds, or null when a transition falls inside that hour. @var array<string, int|null> */
    private static array $epochOffsets = [];

    /** @var array<int, string> */
    private static array $offsetLabels = [];

    private const int MEMO_LIMIT = 65536;

    public static function utc(): DateTimeZone
    {
        return self::zone('UTC');
    }

    /** @throws Exception when PHP does not know the zone */
    public static function zone(string $name): DateTimeZone
    {
        return self::$zones[$name] ??= new DateTimeZone($name);
    }

    /** A fraction-of-a-second string truncated or zero-padded to milliseconds. */
    public static function millis(string $fraction): string
    {
        return substr(str_pad($fraction, 3, '0'), 0, 3);
    }

    /**
     * Date/time text → `YYYY-MM-DDTHH:MM:SS.mmmZ`, or null when it is not a date.
     * A date without a clock is midnight. A trailing offset is folded into UTC
     * when $applyOffset is set; otherwise the wall clock is reported as UTC.
     */
    public static function jsIso(string $text, bool $applyOffset = true): ?string
    {
        // Zone-free text, or a trailing Z, is the wall clock read as UTC: the memoised path applies.
        $plain = $text !== '' && ($text[-1] === 'Z' || $text[-1] === 'z') ? substr($text, 0, -1) : $text;
        $len = strlen($plain);
        if (($len === 10 || $len >= 19) && strcspn($plain, '+-', 10) === $len - 10) {
            return self::zonedToJsIso($plain, self::utc());
        }
        // A trailing `±HH:MM` or `±HHMM` is a fixed-offset zone, which the memo handles like any other.
        if ($len >= 24) {
            $tail = substr($plain, -6);
            $sign = $tail[0];
            if (($sign === '+' || $sign === '-') && $tail[3] === ':' && ctype_digit($tail[1] . $tail[2] . $tail[4] . $tail[5])) {
                return self::zonedToJsIso(rtrim(substr($plain, 0, -6)), $applyOffset ? self::zone($tail) : self::utc());
            }
            $sign = $tail[1];
            if (($sign === '+' || $sign === '-') && ctype_digit(substr($tail, 2))) {
                $offset = $sign . $tail[2] . $tail[3] . ':' . $tail[4] . $tail[5];

                return self::zonedToJsIso(rtrim(substr($plain, 0, -5)), $applyOffset ? self::zone($offset) : self::utc());
            }
        }
        $parts = self::parse($text);
        if ($parts === null) {
            return null;
        }
        [$stamp, $millis, $zone] = $parts;
        if ($applyOffset && $zone !== '' && strcasecmp($zone, 'Z') !== 0) {
            $stamp = self::toUtc($stamp, $zone);
        }

        return $stamp . '.' . $millis . 'Z';
    }

    /**
     * Wall-clock text interpreted in $zone, rendered as `YYYY-MM-DDTHH:MM:SS.mmmZ`.
     * Mirrors `new Date(y, m, d, h, i, s, ms)` + `toISOString()` in a Node process
     * running in that zone. Invalid dates are null.
     */
    public static function zonedToJsIso(string $text, DateTimeZone $zone): ?string
    {
        $clock = strlen($text) === 10 ? $text . ' 00:00:00' : $text;
        $len = strlen($clock);
        $millis = '000';
        if ($len !== 19) {
            if ($len < 21 || $clock[19] !== '.' || ! ctype_digit($fraction = substr($clock, 20))) {
                return self::zonedToJsIsoSlow($text, $zone);
            }
            $millis = self::millis($fraction);
        }
        if ($clock[13] !== ':' || $clock[16] !== ':') {
            return self::zonedToJsIsoSlow($text, $zone);
        }
        $prefix = self::hourPrefix(substr($clock, 0, 13), $zone);
        if ($prefix === null) {
            return self::zonedToJsIsoSlow($text, $zone);
        }
        $minute = $clock[14] . $clock[15];
        $second = $clock[17] . $clock[18];
        if ($prefix === false || ! ctype_digit($minute . $second) || $minute > '59' || $second > '59') {
            return null;
        }

        return $prefix . ':' . $minute . ':' . $second . '.' . $millis . 'Z';
    }

    private static function zonedToJsIsoSlow(string $text, DateTimeZone $zone): ?string
    {
        $parts = self::parse($text);
        if ($parts === null) {
            return null;
        }
        [$stamp, $millis] = $parts;

        return self::toUtc($stamp, $zone) . '.' . $millis . 'Z';
    }

    /** @param string $dateHour 'YYYY-MM-DD HH' or 'YYYY-MM-DDTHH' */
    private static function hourPrefix(string $dateHour, DateTimeZone $zone): string|false|null
    {
        $key = $zone->getName() . '|' . $dateHour;
        if (array_key_exists($key, self::$hourPrefixes)) {
            return self::$hourPrefixes[$key];
        }
        if (count(self::$hourPrefixes) >= self::MEMO_LIMIT) {
            self::$hourPrefixes = [];
        }
        if ($dateHour[4] !== '-' || $dateHour[7] !== '-' || ($dateHour[10] !== ' ' && $dateHour[10] !== 'T')
            || ! ctype_digit(substr($dateHour, 0, 4) . substr($dateHour, 5, 2) . substr($dateHour, 8, 2) . substr($dateHour, 11, 2))) {
            return self::$hourPrefixes[$key] = null; // not the fixed-width shape; the regex decides
        }
        [$year, $month, $day, $hour] = [(int) substr($dateHour, 0, 4), (int) substr($dateHour, 5, 2), (int) substr($dateHour, 8, 2), (int) substr($dateHour, 11, 2)];
        if (! checkdate($month, $day, $year) || $hour > 23) {
            return self::$hourPrefixes[$key] = false;
        }
        $stamp = substr_replace($dateHour, 'T', 10, 1);
        $first = new DateTimeImmutable($stamp . ':00:00', $zone)->getTimestamp();
        $last = new DateTimeImmutable($stamp . ':59:59', $zone)->getTimestamp();
        $offset = gmmktime($hour, 0, 0, $month, $day, $year) - $first; // what PHP applied, DST gaps included
        $stable = $last - $first === 3599 && $offset % 3600 === 0;

        return self::$hourPrefixes[$key] = $stable ? gmdate('Y-m-d\TH', $first) : null;
    }

    /**
     * `[$stamp 'Y-m-d\TH:i:s', $millis, $zone]` for date/time text, or null.
     * Validates the calendar date and clock; `0000-00-00` style values are null.
     *
     * @return array{0: string, 1: string, 2: string}|null
     */
    public static function parse(string $text): ?array
    {
        if (preg_match(self::DATETIME_TEXT, trim($text), $m) !== 1) {
            return null;
        }
        if (! checkdate((int) $m[2], (int) $m[3], (int) $m[1])) {
            return null;
        }
        $clock = '00:00:00';
        if (isset($m[4])) {
            if ($m[4] > '23' || $m[5] > '59' || $m[6] > '59') {
                return null;
            }
            $clock = $m[4] . ':' . $m[5] . ':' . $m[6];
        }

        return [
            $m[1] . '-' . $m[2] . '-' . $m[3] . 'T' . $clock,
            self::millis($m[7] ?? ''),
            $m[8] ?? '',
        ];
    }

    /** `Y-m-d\TH:i:s` wall clock in $zone → the same instant's UTC wall clock. */
    public static function toUtc(string $stamp, DateTimeZone|string $zone): string
    {
        $zone = is_string($zone) ? self::zone($zone) : $zone;
        $prefix = strlen($stamp) === 19 ? self::hourPrefix(substr($stamp, 0, 13), $zone) : null;
        if (is_string($prefix)) {
            return $prefix . substr($stamp, 13);
        }

        return new DateTimeImmutable($stamp, $zone)->setTimezone(self::utc())->format('Y-m-d\TH:i:s');
    }

    /**
     * An epoch second's wall clock in $zone: `['Y-m-d H:i:s', offsetSeconds]`.
     * The offset is memoised per UTC hour; hours containing a transition take the exact path.
     *
     * @return array{0: string, 1: int}
     */
    public static function localClock(int $epoch, DateTimeZone $zone): array
    {
        $key = $zone->getName() . '|' . intdiv($epoch, 3600);
        if (! array_key_exists($key, self::$epochOffsets)) {
            if (count(self::$epochOffsets) >= self::MEMO_LIMIT) {
                self::$epochOffsets = [];
            }
            $start = intdiv($epoch, 3600) * 3600;
            $offset = $zone->getOffset(new DateTimeImmutable('@' . $start));
            self::$epochOffsets[$key] = $offset === $zone->getOffset(new DateTimeImmutable('@' . ($start + 3599))) ? $offset : null;
        }
        $offset = self::$epochOffsets[$key];
        if ($offset === null) {
            $local = new DateTimeImmutable('@' . $epoch)->setTimezone($zone);

            return [$local->format('Y-m-d H:i:s'), $local->getOffset()];
        }

        return [gmdate('Y-m-d H:i:s', $epoch + $offset), $offset];
    }

    /** A DateTimeInterface rendered as `Y-m-d\TH:i:s` in UTC. */
    public static function utcStamp(DateTimeInterface $value): string
    {
        return gmdate('Y-m-d\TH:i:s', $value->getTimestamp());
    }

    /** `±HHMM[SS]` for an offset in seconds. */
    public static function offsetLabel(int $offset): string
    {
        return self::$offsetLabels[$offset] ??= self::formatOffset($offset);
    }

    private static function formatOffset(int $offset): string
    {
        $sign = $offset < 0 ? '-' : '+';
        $offset = abs($offset);
        $label = sprintf('%s%02d%02d', $sign, intdiv($offset, 3600), intdiv($offset % 3600, 60));

        return $offset % 60 !== 0 ? $label . sprintf('%02d', $offset % 60) : $label;
    }

    /**
     * The zone Node would use for `new Date(...)`: TZ when it names a zone PHP
     * knows, then the OS zone, then PHP's date.timezone (often UTC in CLI).
     */
    public static function localZone(): DateTimeZone
    {
        $env = getenv('TZ');
        $key = is_string($env) ? $env : '';
        if (self::$localZone instanceof DateTimeZone && self::$localZoneKey === $key) {
            return self::$localZone;
        }

        $candidates = [$key];
        if (is_link('/etc/localtime')) {
            $target = readlink('/etc/localtime');
            $pos = $target === false ? false : strrpos($target, 'zoneinfo/');
            $candidates[] = $pos === false ? '' : substr($target, $pos + strlen('zoneinfo/'));
        }

        $zone = date_default_timezone_get();
        $known = DateTimeZone::listIdentifiers(DateTimeZone::ALL_WITH_BC);
        foreach ($candidates as $candidate) {
            if ($candidate !== '' && in_array($candidate, $known, true)) {
                $zone = $candidate;
                break;
            }
        }
        self::$localZoneKey = $key;

        return self::$localZone = self::zone($zone);
    }
}
