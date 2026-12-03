<?php

declare(strict_types=1);

namespace Quill\Helpers;

use Google\Cloud\Core\Exception\ServiceException;
use mysqli_sql_exception;
use PDOException;
use Quill\Exception\ConnectionException;
use Quill\Exception\HttpException;
use Quill\Exception\QueryException;
use Quill\Exception\QuillRequestError;
use Quill\Http\HttpResponse;
use Throwable;

/** Formats and logs every SDK failure. Same strings and field names as the Node SDK's reportError. */
final class ErrorReporter
{
    private const string PG_WIRE = 'severity code detail hint position internalQuery schema table column constraint routine syscall address port';

    /** The diagnostic fields each database engine reports, in order. One the driver does not expose is left out. */
    private const array DATABASE_FIELDS = [
        'postgres' => self::PG_WIRE,
        'redshift' => self::PG_WIRE,
        'mysql' => 'code errno sqlState sqlMessage syscall address port',
        'mssql' => 'code number state class lineNumber serverName procName',
        'snowflake' => 'code sqlState data',
        'bigquery' => 'code reason location',
        'clickhouse' => 'code type',
        'databricks' => 'code errorCode sqlState',
    ];

    /** The diagnostic fields each origin reports, in order. */
    private const array FIELDS = self::DATABASE_FIELDS + [
        'metadata' => 'status code address port body',
        'cache' => 'code address port',
        'sdk' => '',
    ];

    /** What each origin is called on `error`. */
    private const array LABELS = [
        'postgres' => 'PostgreSQL',
        'redshift' => 'Redshift',
        'mysql' => 'MySQL',
        'mssql' => 'SQL Server',
        'snowflake' => 'Snowflake',
        'bigquery' => 'BigQuery',
        'clickhouse' => 'ClickHouse',
        'databricks' => 'Databricks',
        'metadata' => 'Quill server',
        'cache' => 'Cache',
        'sdk' => 'Quill SDK',
    ];

    /** The three failures `error` words itself, the same on every engine. Any other failure keeps the database's message. */
    private const array SENTENCES = [
        'The login was rejected.',
        'The database user does not have permission to run this query.',
        'The query timed out or was cancelled.',
    ];

    private const array PG_CODES = ['28000 28P01', '42501', '57014'];

    /** The codes each engine gives those three failures, in that order. */
    private const array ENGINE_CODES = [
        'postgres' => self::PG_CODES,
        'redshift' => self::PG_CODES,
        'mysql' => ['1045 1698', '1044 1142 1143 1227', '1317 3024'],
        // 28000 is the SQLSTATE the ODBC driver gives a rejected login, and HYT00 (S1T00 before ODBC 3) a timeout.
        'mssql' => ['18456 28000', '229 230 262', 'HYT00 S1T00'],
        'snowflake' => ['390100', '42501', '57014'],
        'clickhouse' => ['516', '497', '159 394'],
        // An HTTP status, and the `reason` of a BigQuery error.
        'bigquery' => ['401', 'accessDenied', 'timeout stopped'],
        'databricks' => ['401', '42501', '57KD0 HY008'],
    ];

    /** The fields above that hold a code. */
    private const array CODE_FIELDS = ['code', 'errno', 'number', 'sqlState', 'errorCode', 'reason'];

    /**
     * When each background line was last logged, and the repeats skipped since. The tests clear it.
     *
     * @var array<string, array{at: int, skipped: int}>
     */
    public static array $repeats = [];

    /** The origin a database type reports under. `postgresql` is `postgres`; a type with no driver is `sdk`. */
    public static function originOf(mixed $databaseType): string
    {
        $name = is_string($databaseType) ? strtolower($databaseType) : '';
        $origin = $name === 'postgresql' ? 'postgres' : $name;

        return isset(self::DATABASE_FIELDS[$origin]) ? $origin : 'sdk';
    }

    /** Reports a failure once: an error that was already reported is returned as it is. */
    public static function request(string $origin, string $context, mixed $err): QuillRequestError
    {
        return $err instanceof QuillRequestError
            ? $err
            : new QuillRequestError($origin, ...self::report('request', $origin, $context, $err));
    }

    /** Logs a failure that the call survived. */
    public static function background(string $origin, string $context, mixed $err): void
    {
        self::report('background', $origin, $context, $err);
    }

    /**
     * Builds the full and public strings for one failure, logs the full one, and
     * says whether the peer never answered. The full string is the raw failure
     * with its fields; the public one says what it means.
     *
     * @return array{string, string, bool}
     */
    private static function report(string $kind, string $origin, string $context, mixed $err): array
    {
        $fallback = match (true) {
            $context === 'connect' => 'Could not connect',
            $origin === 'metadata' => 'Metadata request failed',
            default => ucfirst(str_replace(':', ' ', $context)) . ' failed',
        };
        $full = $origin . ': ' . self::describe($origin, $fallback, $err, true);
        $line = "[quill] {$kind} {$origin} {$context}: {$full}";
        if ($kind === 'request') {
            error_log($line);
        } else {
            self::logBackground($line);
        }
        // The Quill server's own message reaches the caller as the server wrote
        // it, because clients match on its text.
        $sent = $origin === 'metadata' && $err instanceof HttpResponse ? ($err->json()['error'] ?? null) : null;

        return [
            $full,
            is_string($sent) && trim($sent) !== '' ? $sent : self::LABELS[$origin] . ': ' . self::translate($origin, $context, $fallback, $err),
            self::unreachable($context, $err),
        ];
    }

    /** What `error` says: one of the SDK's own sentences, or the failure's message. */
    private static function translate(string $origin, string $context, string $fallback, mixed $err): string
    {
        $read = $err instanceof Throwable || $err instanceof HttpResponse ? self::read($err) : [];
        foreach (self::ENGINE_CODES[$origin] ?? [] as $failure => $codes) {
            // No statement runs while connecting: there, the ODBC driver's timeout code is a login that nothing answered.
            if ($context === 'connect' && $failure === 2) {
                continue;
            }
            foreach (self::CODE_FIELDS as $name) {
                $value = $read[$name] ?? '';
                if (is_scalar($value) && $value !== '' && in_array((string) $value, explode(' ', $codes), true)) {
                    return self::SENTENCES[$failure];
                }
            }
        }
        if (self::unreachable($context, $err)) {
            return isset(self::DATABASE_FIELDS[$origin]) ? 'Connection to database failed.' : 'The connection failed.';
        }

        return self::describe($origin, $fallback, $err, false);
    }

    /** The failure's message, followed by its fields when `$fields` is set. */
    private static function describe(string $origin, string $fallback, mixed $err, bool $fields): string
    {
        if (!$err instanceof Throwable && !$err instanceof HttpResponse) {
            return is_scalar($err) && $err !== '' ? (string) $err : $fallback;
        }
        $read = self::read($err);
        $text = is_string($read['message']) ? trim($read['message']) : '';
        // PDO's Postgres text is the severity and the message, then the statement with a caret, then any
        // detail and hint. `error` carries the message alone, as the other SDKs' does. The log keeps it all.
        if (!$fields && $err instanceof PDOException && (self::DATABASE_FIELDS[$origin] ?? '') === self::PG_WIRE) {
            $line = explode("\n", $text, 2)[0];
            $text = trim(preg_replace('/^\p{Lu}+:\s+/u', '', $line) ?? $line);
        }
        // One line.
        $message = $text !== '' ? preg_replace('/\s*\n\s*/', ' ', $text) : null;
        $summary = $message ?? $fallback;
        $parts = [];
        foreach ($fields ? explode(' ', self::FIELDS[$origin]) : [] as $name) {
            $value = $read[$name] ?? null;
            if (!in_array($value, [null, '', 0, $message], true)) {
                $parts[] = $name . ': ' . (is_string($value) ? $value : json_encode($value));
            }
        }

        return $parts !== [] ? $summary . ' (' . implode('; ', $parts) . ')' : $summary;
    }

    /**
     * The message and fields a failure carries natively, under the field names above.
     *
     * @return array<string, mixed>
     */
    private static function read(Throwable|HttpResponse $err): array
    {
        if ($err instanceof HttpResponse) {
            // A response from the Quill server: its `error` is the message.
            $data = $err->json();
            $sent = is_array($data) ? ($data['error'] ?? null) : null;

            return [
                'message' => is_array($sent) ? json_encode($sent) : $sent,
                'status' => $err->status,
                'body' => is_array($data) ? null : substr($err->body, 0, 500),
            ];
        }
        $message = $err->getMessage();

        return match (true) {
            // errorInfo is [SQLSTATE, driver code, driver text]. pdo_sqlsrv's driver code is the server's error number.
            $err instanceof PDOException => [
                'message' => $err->errorInfo[2] ?? $message,
                'code' => $err->errorInfo[0] ?? $err->getCode(),
                'number' => $err->errorInfo[1] ?? null,
            ],
            $err instanceof mysqli_sql_exception => ['message' => $message, 'errno' => $err->getCode(), 'sqlState' => $err->getSqlState()],
            $err instanceof QueryException, $err instanceof ConnectionException => $err->fields + ['message' => $message],
            // The message is the response body, whose `error.errors[0]` has `message`, `reason` and `location`.
            $err instanceof ServiceException => (array) (json_decode($message, true)['error']['errors'][0] ?? null)
                + ['message' => $message, 'code' => $err->getCode()],
            default => ['message' => $message, 'code' => $err->getCode()],
        };
    }

    /** True when the peer never answered: the driver could not connect, or no HTTP response arrived. */
    private static function unreachable(string $context, mixed $err): bool
    {
        // SQLSTATE class 08 is a failed connection. The ODBC driver reports an unanswered login as a timeout;
        // once connected, its timeout is a statement that ran too long.
        $states = $context === 'connect' ? '/^(08|HYT|S1T)/' : '/^08/';

        return match (true) {
            $err instanceof PDOException, $err instanceof ConnectionException => preg_match($states, (string) (self::read($err)['code'] ?? '')) === 1,
            // CR_CONNECTION_ERROR, CR_CONN_HOST_ERROR, CR_UNKNOWN_HOST: the client library's socket failures.
            $err instanceof mysqli_sql_exception => in_array($err->getCode(), [2002, 2003, 2005], true),
            // HttpClient puts curl's error number on a request that got no response.
            $err instanceof HttpException => $err->getCode() !== 0,
            default => false,
        };
    }

    /** Logs a background line. One that keeps repeating is logged once a minute, with a count. */
    private static function logBackground(string $line): void
    {
        $last = self::$repeats[$line] ?? null;
        if ($last !== null && time() - $last['at'] < 60) {
            self::$repeats[$line]['skipped']++;

            return;
        }
        // A line carries text from the failure, so the map is emptied before it grows without limit.
        if (count(self::$repeats) >= 1000) {
            self::$repeats = [];
        }
        self::$repeats[$line] = ['at' => time(), 'skipped' => 0];
        error_log($line . (empty($last['skipped']) ? '' : " ({$last['skipped']} more since last logged)"));
    }
}
