<?php

declare(strict_types=1);

namespace Quill\Helpers;

class TextHelper
{
    public static function capitalize(string $text): string
    {
        if ($text === '') {
            return $text;
        }
        return strtoupper($text[0]) . substr($text, 1);
    }

    public static function depluralize(string $text): string
    {
        if (str_ends_with($text, 'ies')) {
            return substr($text, 0, -3) . 'y';
        }
        if (str_ends_with($text, 's')) {
            return substr($text, 0, -1);
        }
        return $text;
    }
}
