<?php

declare(strict_types=1);

namespace Quill\Tests;

use Google\Cloud\Core\Exception\BadRequestException;
use Google\Cloud\Core\Exception\ServiceException;
use mysqli_sql_exception;
use PDOException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Quill\Exception\ClickHouseException;
use Quill\Exception\ConnectionException;
use Quill\Exception\HttpException;
use Quill\Exception\QueryException;
use Quill\Exception\QuillRequestError;
use Quill\Helpers\ErrorReporter;
use Quill\Http\HttpResponse;
use ReflectionProperty;
use RuntimeException;

/** The cases of the Node SDK's reportError.uspec.ts, with the errors this SDK's drivers raise. */
class ErrorReporterTest extends TestCase
{
    use ReadsLogs;

    protected function setUp(): void
    {
        ErrorReporter::$repeats = [];
    }

    /** A PDOException as the driver fills it: errorInfo is [SQLSTATE, driver code, driver text]. */
    private static function pdo(string $sqlState, int $driverCode, string $text): PDOException
    {
        $error = new PDOException("SQLSTATE[{$sqlState}]: {$driverCode} {$text}");
        $error->errorInfo = [$sqlState, $driverCode, $text];

        return $error;
    }

    private static function mysql(string $message, int $errno, string $sqlState): mysqli_sql_exception
    {
        $error = new mysqli_sql_exception($message, $errno);
        new ReflectionProperty($error, 'sqlstate')->setValue($error, $sqlState);

        return $error;
    }

    /** @return array<string, array{string, string, mixed, string, string, bool}> origin, context, error, full, public, unreachable */
    public static function cases(): array
    {
        $refused = 'connection to server at "10.0.0.1", port 5432 failed: Connection refused';
        $rejected = 'connection to server at "10.0.0.1", port 5432 failed: FATAL:  password authentication failed for user "bob"';
        $undefined = "ERROR:  column \"foo\" does not exist\nLINE 1: select foo\n               ^";
        $odbc = '[Microsoft][ODBC Driver 18 for SQL Server]';
        $curl = 'Failed to connect to 127.0.0.1 port 8080 after 0 ms: Could not connect to server';

        return [
            'a pdo error that arrived with no text' => [
                'redshift', 'query', self::pdo('59002', 7, ''),
                'redshift: Query failed (code: 59002)', 'Redshift: Query failed', false,
            ],
            'a pg statement error, as libpq words it' => [
                'postgres', 'query', self::pdo('42703', 7, $undefined),
                'postgres: ERROR:  column "foo" does not exist LINE 1: select foo ^ (code: 42703)', 'PostgreSQL: column "foo" does not exist', false,
            ],
            'a pg statement error with a detail and a hint' => [
                'redshift', 'query', self::pdo('42883', 7, "ERROR:  operator does not exist: integer = text\nLINE 1: select 1 = 'a'::text\n                 ^\nHINT:  No operator matches the given name and argument types."),
                "redshift: ERROR:  operator does not exist: integer = text LINE 1: select 1 = 'a'::text ^ HINT:  No operator matches the given name and argument types. (code: 42883)",
                'Redshift: operator does not exist: integer = text', false,
            ],
            'a pg error whose severity is in another language' => [
                'postgres', 'query', self::pdo('42703', 7, "FEHLER:  Spalte »foo« existiert nicht\nZEILE 1: select foo\n                ^"),
                'postgres: FEHLER:  Spalte »foo« existiert nicht ZEILE 1: select foo ^ (code: 42703)', 'PostgreSQL: Spalte »foo« existiert nicht', false,
            ],
            'a pdo_sqlsrv error, whose text is left as it is' => [
                'mssql', 'query', self::pdo('42000', 102, "{$odbc}[SQL Server]Incorrect syntax near 'selec'.\nERROR: not a severity"),
                "mssql: {$odbc}[SQL Server]Incorrect syntax near 'selec'. ERROR: not a severity (code: 42000; number: 102)",
                "SQL Server: {$odbc}[SQL Server]Incorrect syntax near 'selec'. ERROR: not a severity", false,
            ],
            'a refused pg connect, whose text names the host' => [
                'postgres', 'connect', self::pdo('08006', 7, $refused),
                "postgres: {$refused} (code: 08006)", 'PostgreSQL: Connection to database failed.', true,
            ],
            // Known limit: pdo_pgsql gives every failed connect SQLSTATE 08006, so a rejected login reads as a failed connection.
            'a pg login the server rejected' => [
                'postgres', 'connect', self::pdo('08006', 7, $rejected),
                "postgres: {$rejected} (code: 08006)", 'PostgreSQL: Connection to database failed.', true,
            ],
            'a pdo_sqlsrv statement error' => [
                'mssql', 'query', self::pdo('42S02', 208, "{$odbc}[SQL Server]Invalid object name 'orders'."),
                "mssql: {$odbc}[SQL Server]Invalid object name 'orders'. (code: 42S02; number: 208)", "SQL Server: {$odbc}[SQL Server]Invalid object name 'orders'.", false,
            ],
            'an ODBC statement error' => [
                'mssql', 'query', new QueryException("{$odbc}[SQL Server]Invalid object name 'orders'.", fields: ['code' => 'S0002']),
                "mssql: {$odbc}[SQL Server]Invalid object name 'orders'. (code: S0002)", "SQL Server: {$odbc}[SQL Server]Invalid object name 'orders'.", false,
            ],
            'an ODBC connect that nothing answered' => [
                'mssql', 'connect', new ConnectionException("{$odbc}Login timeout expired", fields: ['code' => 'S1T00']),
                "mssql: {$odbc}Login timeout expired (code: S1T00)", 'SQL Server: Connection to database failed.', true,
            ],
            // The driver gives both of these SQLSTATE HYT00. Which one it is depends on whether a statement was running.
            'a pdo_sqlsrv statement that ran out of time' => [
                'mssql', 'query', self::pdo('HYT00', 0, "{$odbc}Query timeout expired"),
                "mssql: {$odbc}Query timeout expired (code: HYT00)", 'SQL Server: The query timed out or was cancelled.', false,
            ],
            'a pdo_sqlsrv login that nothing answered' => [
                'mssql', 'connect', self::pdo('HYT00', 0, "{$odbc}Login timeout expired"),
                "mssql: {$odbc}Login timeout expired (code: HYT00)", 'SQL Server: Connection to database failed.', true,
            ],
            'an ODBC statement that ran out of time' => [
                'mssql', 'query', new QueryException('Timeout: Request failed to complete in 15000ms', fields: ['code' => 'S1T00']),
                'mssql: Timeout: Request failed to complete in 15000ms (code: S1T00)', 'SQL Server: The query timed out or was cancelled.', false,
            ],
            'an SDK connection error that carries no state' => [
                'mssql', 'connect', new ConnectionException('No Microsoft ODBC Driver for SQL Server is installed.'),
                'mssql: No Microsoft ODBC Driver for SQL Server is installed.', 'SQL Server: No Microsoft ODBC Driver for SQL Server is installed.', false,
            ],
            'a MySQL statement error' => [
                'mysql', 'query', self::mysql("Unknown column 'x' in 'field list'", 1054, '42S22'),
                "mysql: Unknown column 'x' in 'field list' (errno: 1054; sqlState: 42S22)", "MySQL: Unknown column 'x' in 'field list'", false,
            ],
            'a MySQL refused connect' => [
                'mysql', 'connect', self::mysql('Connection refused', 2002, 'HY000'),
                'mysql: Connection refused (errno: 2002; sqlState: HY000)', 'MySQL: Connection to database failed.', true,
            ],
            'a MySQL login the server rejected' => [
                'mysql', 'connect', self::mysql("Access denied for user 'bob'@'10.0.0.9' (using password: YES)", 1045, '28000'),
                "mysql: Access denied for user 'bob'@'10.0.0.9' (using password: YES) (errno: 1045; sqlState: 28000)", 'MySQL: The login was rejected.', false,
            ],
            'a Snowflake statement error' => [
                'snowflake', 'query', new QueryException('SQL compilation error: invalid identifier FOO', fields: [
                    'code' => '000904', 'sqlState' => '42000', 'data' => ['errorCode' => '000904', 'sqlState' => '42000'],
                ]),
                'snowflake: SQL compilation error: invalid identifier FOO (code: 000904; sqlState: 42000; data: {"errorCode":"000904","sqlState":"42000"})', 'Snowflake: SQL compilation error: invalid identifier FOO', false,
            ],
            'a BigQuery error, whose message is the response body' => [
                'bigquery', 'query', new BadRequestException((string) json_encode(['error' => [
                    'code' => 400,
                    'message' => 'Unrecognized name: foo at [1:8]',
                    'errors' => [['message' => 'Unrecognized name: foo at [1:8]', 'reason' => 'invalidQuery', 'location' => 'query']],
                ]]), 400),
                'bigquery: Unrecognized name: foo at [1:8] (code: 400; reason: invalidQuery; location: query)', 'BigQuery: Unrecognized name: foo at [1:8]', false,
            ],
            'a ClickHouse exception' => [
                'clickhouse', 'query', new ClickHouseException('Unknown table expression identifier t', '60', 'UNKNOWN_TABLE'),
                'clickhouse: Unknown table expression identifier t (code: 60; type: UNKNOWN_TABLE)', 'ClickHouse: Unknown table expression identifier t', false,
            ],
            'a Databricks statement error' => [
                'databricks', 'query', new QueryException('[TABLE_OR_VIEW_NOT_FOUND] The table `t` cannot be found.', fields: ['errorCode' => 'BAD_REQUEST', 'sqlState' => '42P01']),
                'databricks: [TABLE_OR_VIEW_NOT_FOUND] The table `t` cannot be found. (errorCode: BAD_REQUEST; sqlState: 42P01)', 'Databricks: [TABLE_OR_VIEW_NOT_FOUND] The table `t` cannot be found.', false,
            ],
            'a warehouse that curl could not reach' => [
                'snowflake', 'query', new HttpException('Could not resolve host: acme.snowflakecomputing.com', 6),
                'snowflake: Could not resolve host: acme.snowflakecomputing.com (code: 6)', 'Snowflake: Connection to database failed.', true,
            ],
            'a metadata 500 whose body is plain text' => [
                'metadata', 'report', new HttpResponse(500, 'Internal Server Error: boom'),
                'metadata: Metadata request failed (status: 500; body: Internal Server Error: boom)', 'Quill server: Metadata request failed', false,
            ],
            'a metadata error body' => [
                'metadata', 'report', new HttpResponse(401, '{"error":"Unauthorized"}'),
                // The server's own message is delivered as the server wrote it.
                'metadata: Unauthorized (status: 401)', 'Unauthorized', false,
            ],
            'a metadata error in a successful response' => [
                'metadata', 'report', new HttpResponse(200, '{"error":"Virtual Table Error: x"}'),
                'metadata: Virtual Table Error: x (status: 200)', 'Virtual Table Error: x', false,
            ],
            'a metadata error body that is not a string' => [
                'metadata', 'report', new HttpResponse(200, '{"error":{"reason":"quota"}}'),
                'metadata: {"reason":"quota"} (status: 200)', 'Quill server: {"reason":"quota"}', false,
            ],
            'an unreachable metadata server' => [
                'metadata', 'report', new HttpException($curl, 7),
                "metadata: {$curl} (code: 7)", 'Quill server: The connection failed.', true,
            ],
            'a plain error with nothing to add' => [
                'postgres', 'query', new RuntimeException('Connection is closed'),
                'postgres: Connection is closed', 'PostgreSQL: Connection is closed', false,
            ],
            'a value that is not an error' => [
                'sdk', 'query', 'You may not pass an empty tenants array.',
                'sdk: You may not pass an empty tenants array.', 'Quill SDK: You may not pass an empty tenants array.', false,
            ],
            'nothing at all' => [
                'cache', 'redis:set', null,
                'cache: Redis set failed', 'Cache: Redis set failed', false,
            ],
        ];
    }

    #[DataProvider('cases')]
    public function testBuildsTheFullAndPublicStringsAndLogsTheFullOneOnce(string $origin, string $context, mixed $err, string $full, string $public, bool $unreachable): void
    {
        $error = ErrorReporter::request($origin, $context, $err);

        $this->assertSame([$full, $public, $unreachable, $origin], [$error->getMessage(), $error->publicMessage, $error->unreachable, $error->origin]);
        $this->assertSame("[quill] request {$origin} {$context}: {$full}", $this->logs());
    }

    /** @return list<array{string, mixed, string}> origin, error, what `error` says after the label */
    public static function translations(): array
    {
        $login = 'The login was rejected.';
        $denied = 'The database user does not have permission to run this query.';
        $timeout = 'The query timed out or was cancelled.';
        $bigQuery = static fn(string $message, string $reason): ServiceException => new ServiceException((string) json_encode(['error' => [
            'code' => 403, 'message' => $message, 'errors' => [['message' => $message, 'reason' => $reason]],
        ]]), 403);

        return [
            ['mssql', self::pdo('28000', 18456, "Login failed for user 'bob'."), $login],
            ['mssql', new ConnectionException("Login failed for user 'bob'.", fields: ['code' => '28000']), $login],
            ['snowflake', new QueryException('Incorrect username or password', fields: ['code' => '390100']), $login],
            ['clickhouse', new ClickHouseException('Authentication failed', '516', 'AUTHENTICATION_FAILED'), $login],
            ['databricks', new QueryException('Credential was not sent', fields: ['errorCode' => 401]), $login],
            ['postgres', self::pdo('42501', 7, 'ERROR:  permission denied for table t'), $denied],
            ['mysql', self::mysql('SELECT command denied', 1142, '42000'), $denied],
            ['mssql', self::pdo('42000', 229, 'The SELECT permission was denied'), $denied],
            ['databricks', new QueryException('[INSUFFICIENT_PERMISSIONS]', fields: ['errorCode' => 'BAD_REQUEST', 'sqlState' => '42501']), $denied],
            ['bigquery', $bigQuery('Access Denied', 'accessDenied'), $denied],
            // The same HTTP status, for another reason.
            ['bigquery', $bigQuery('Quota exceeded', 'quotaExceeded'), 'Quota exceeded'],
            ['postgres', self::pdo('57014', 7, 'ERROR:  canceling statement'), $timeout],
            // One engine's code means nothing on another: 516 is ClickHouse's rejected login.
            ['snowflake', new QueryException('Odd', fields: ['code' => '516']), 'Odd'],
            // Nothing matches a failure that carries no code.
            ['mssql', new RuntimeException('Odd'), 'Odd'],
        ];
    }

    #[DataProvider('translations')]
    public function testSaysWhatAFailureMeans(string $origin, mixed $err, string $text): void
    {
        $error = ErrorReporter::request($origin, 'query', $err);

        $this->assertSame($text, explode(': ', $error->publicMessage, 2)[1]);
        $this->assertFalse($error->unreachable);
        $this->logs();
    }

    public function testReturnsAnAlreadyReportedErrorAsItIsWithoutLoggingItAgain(): void
    {
        $first = ErrorReporter::request('mysql', 'query', new RuntimeException('boom'));

        $this->assertInstanceOf(QuillRequestError::class, $first);
        $this->assertSame($first, ErrorReporter::request('sdk', 'schema:lookup', $first));
        $this->assertSame('[quill] request mysql query: mysql: boom', $this->logs());
    }

    public function testOnlyLogsABackgroundCondition(): void
    {
        ErrorReporter::background('cache', 'redis:set', new RuntimeException('Connection refused [tcp://10.0.0.5:6379]', 61));

        $this->assertSame('[quill] background cache redis:set: cache: Connection refused [tcp://10.0.0.5:6379] (code: 61)', $this->logs());
    }

    public function testLogsABackgroundLineThatKeepsRepeatingOnceAMinuteWithACount(): void
    {
        $line = '[quill] background cache redis:set: cache: down';
        $fail = static fn(string $context) => ErrorReporter::background('cache', $context, 'down');
        array_map($fail, ['redis:set', 'redis:set', 'redis:get', 'redis:set']);
        // Half a minute later it is still held back; a minute later it is logged.
        ErrorReporter::$repeats[$line]['at'] -= 30;
        $fail('redis:set');
        ErrorReporter::$repeats[$line]['at'] -= 30;
        $fail('redis:set');

        $this->assertSame(implode("\n", [
            $line,
            '[quill] background cache redis:get: cache: down',
            "{$line} (3 more since last logged)",
        ]), $this->logs());
    }

    public function testEmptiesTheMapOfBackgroundLinesAtAThousand(): void
    {
        ErrorReporter::$repeats = array_fill_keys(array_map(static fn(int $i): string => "line {$i}", range(1, 1000)), ['at' => time(), 'skipped' => 0]);
        ErrorReporter::background('cache', 'redis:get', 'down');

        $this->assertSame([$this->logs()], array_keys(ErrorReporter::$repeats));
    }

    public function testLogsEveryRequestFailureHoweverOftenItRepeats(): void
    {
        ErrorReporter::request('mysql', 'query', 'down');
        ErrorReporter::request('mysql', 'query', 'down');

        $this->assertSame(2, substr_count($this->logs(), '[quill] request mysql query: mysql: down'));
    }

    public function testOriginOf(): void
    {
        $origins = [];
        foreach (['postgresql', 'postgres', 'Redshift', 'MSSQL', 'databricks', 'oracle', 'metadata', 'toString', null] as $databaseType) {
            $origins[] = ErrorReporter::originOf($databaseType);
        }

        // The last four are not database engines, so not a database's origin.
        $this->assertSame(['postgres', 'postgres', 'redshift', 'mssql', 'databricks', 'sdk', 'sdk', 'sdk', 'sdk'], $origins);
    }
}
