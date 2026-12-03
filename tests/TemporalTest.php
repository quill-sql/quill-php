<?php

declare(strict_types=1);

namespace Quill\Tests;

use DateTimeImmutable;
use DateTimeZone;
use PHPUnit\Framework\TestCase;
use Quill\Helpers\Temporal;

/**
 * The memoised hour-prefix paths must be indistinguishable from building a DateTimeImmutable
 * per value. The reference implementations here are the pre-memo code, kept deliberately naive.
 */
final class TemporalTest extends TestCase
{
    /** Whole-hour, half-hour, 45-minute, and 30-minute-DST zones, plus UTC. */
    private const array ZONES = ['America/New_York', 'UTC', 'Europe/London', 'Asia/Kolkata', 'Asia/Kathmandu', 'America/St_Johns', 'Australia/Lord_Howe', 'Pacific/Chatham'];

    /** UTC instants that start a window covering a DST transition in at least one zone above. */
    private const array WINDOWS = ['2024-03-10 00:00:00', '2024-11-03 00:00:00', '2024-03-31 00:00:00', '2024-10-27 00:00:00', '2024-04-07 00:00:00', '2024-10-06 01:00:00', '2024-04-07 02:00:00', '2024-09-29 01:00:00'];

    private function referenceZoned(string $text, DateTimeZone $zone): ?string
    {
        $parts = Temporal::parse($text);
        if ($parts === null) {
            return null;
        }

        return new DateTimeImmutable($parts[0], $zone)->setTimezone(new DateTimeZone('UTC'))->format('Y-m-d\TH:i:s') . '.' . $parts[1] . 'Z';
    }

    /** @return list<string> every minute of every window, as wall-clock text */
    private function transitionMinutes(): array
    {
        $texts = [];
        foreach (self::WINDOWS as $start) {
            $epoch = new DateTimeImmutable($start, new DateTimeZone('UTC'))->getTimestamp();
            for ($m = 0; $m < 300; $m++) {
                $texts[] = gmdate('Y-m-d H:i:s', $epoch + $m * 60);
            }
        }

        return $texts;
    }

    public function testZonedToJsIsoMatchesDateTimeImmutableAcrossTransitions(): void
    {
        $texts = $this->transitionMinutes();
        foreach (self::ZONES as $name) {
            $zone = new DateTimeZone($name);
            foreach ($texts as $text) {
                $this->assertSame($this->referenceZoned($text, $zone), Temporal::zonedToJsIso($text, $zone), "$name $text");
                $this->assertSame($this->referenceZoned($text, $zone), Temporal::zonedToJsIso($text, $zone), "$name $text (memo hit)");
            }
        }
    }

    public function testZonedToJsIsoEdgeShapes(): void
    {
        $cases = [
            '0000-00-00 00:00:00', '0000-00-00', '2024-02-29 12:00:00', '2023-02-29 12:00:00', '2024-13-01 00:00:00',
            '2024-01-01 24:00:00', '2024-01-01 23:60:00', '2024-01-01 23:59:60', '2024-01-01 23:59:59.5', '2024-01-01 23:59:59.123456',
            '2024-01-01 23:59:59.', '2024-01-01T23:59:59', '2024-1-01 00:00:00', '2024-01-01 ab:00:00', '2024-01-01 00:0a:00',
            '2024-01-01 23:59:5x', '2024-01-01', '2024-01-0a', '9999-12-31 23:59:59', '1900-01-01 00:00:00',
            ' 2024-01-01 00:00:00 ', 'garbage', '',
        ];
        foreach (self::ZONES as $name) {
            $zone = new DateTimeZone($name);
            foreach ($cases as $text) {
                $this->assertSame($this->referenceZoned($text, $zone), Temporal::zonedToJsIso($text, $zone), "$name \"$text\"");
            }
        }
    }

    public function testJsIsoFastPathMatchesRegexPath(): void
    {
        $cases = [
            ['2024-06-15T12:30:00Z', '2024-06-15T12:30:00.000Z'],
            ['2024-06-15T12:30:00.456Z', '2024-06-15T12:30:00.456Z'],
            ['2024-06-15 12:30:00.456', '2024-06-15T12:30:00.456Z'],
            ['2024-06-15 12:30:00z', '2024-06-15T12:30:00.000Z'],
            ['2024-06-15', '2024-06-15T00:00:00.000Z'],
            ['2024-06-15 14:30:00+02:00', '2024-06-15T12:30:00.000Z'],
            ['2024-06-15 14:30:00.250 -05:00', '2024-06-15T19:30:00.250Z'],
            ['2024-06-15 14:30:00 +0530', '2024-06-15T09:00:00.000Z'],
            ['2024-06-15T14:30:00-0500', '2024-06-15T19:30:00.000Z'],
            ['2024-06-15 14:30:00.1234567 -05:00', '2024-06-15T19:30:00.123Z'],
            ['2024-02-30 14:30:00+02:00', null],
            ['-0001-01-01 00:00:00', null],
            ['2024-02-30', null],
            ['Z', null],
            ['not a date', null],
        ];
        foreach ($cases as [$text, $want]) {
            $this->assertSame($want, Temporal::jsIso($text), $text);
        }
        $this->assertSame('2024-06-15T14:30:00.000Z', Temporal::jsIso('2024-06-15 14:30:00+02:00', false));
    }

    public function testToUtcMemoMatchesDateTimeImmutable(): void
    {
        foreach (self::ZONES as $name) {
            $zone = new DateTimeZone($name);
            foreach ($this->transitionMinutes() as $text) {
                $stamp = substr_replace($text, 'T', 10, 1);
                $want = new DateTimeImmutable($stamp, $zone)->setTimezone(new DateTimeZone('UTC'))->format('Y-m-d\TH:i:s');
                $this->assertSame($want, Temporal::toUtc($stamp, $zone), "$name $stamp");
                $this->assertSame($want, Temporal::toUtc($stamp, $name), "$name $stamp (by name)");
            }
        }
    }

    public function testLocalClockMatchesDateTimeImmutableAcrossTransitions(): void
    {
        foreach (self::ZONES as $name) {
            $zone = new DateTimeZone($name);
            foreach (self::WINDOWS as $start) {
                $epoch = new DateTimeImmutable($start, new DateTimeZone('UTC'))->getTimestamp();
                for ($m = 0; $m < 300; $m++) {
                    $t = $epoch + $m * 60 + 17;
                    $local = new DateTimeImmutable('@' . $t)->setTimezone($zone);
                    $this->assertSame([$local->format('Y-m-d H:i:s'), $local->getOffset()], Temporal::localClock($t, $zone), "$name @$t");
                }
            }
        }
    }

    public function testUtcStampIgnoresTheValuesZone(): void
    {
        $value = new DateTimeImmutable('2024-06-15 14:30:00.123456', new DateTimeZone('Asia/Kolkata'));
        $this->assertSame('2024-06-15T09:00:00', Temporal::utcStamp($value));
    }
}
