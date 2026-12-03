<?php

declare(strict_types=1);

namespace Quill\Config;

class Constants
{
    public const string ENV = 'production';

    public const string HOST = 'https://api.quill.co';

    // node-sdk: QUILL_ENV=development -> localhost, otherwise api.quill.co (ENV const kept as fallback)
    public static function host(): string
    {
        $env = getenv('QUILL_ENV') ?: ($_ENV['QUILL_ENV'] ?? null);
        return $env === 'development' ? 'http://localhost:8080' : self::HOST;
    }
}
