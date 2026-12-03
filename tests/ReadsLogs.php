<?php

declare(strict_types=1);

namespace Quill\Tests;

/** Reads what a test wrote with error_log(). PHPUnit sends it to a file for the length of each test. */
trait ReadsLogs
{
    /** What was logged so far, without the timestamp PHP puts on each entry of a log file. */
    private function logs(): string
    {
        $this->expectErrorLog();

        return rtrim((string) preg_replace('/^\[[^\]]*\] (?=\[quill\])/m', '', (string) file_get_contents((string) ini_get('error_log'))));
    }
}
