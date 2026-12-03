<?php

declare(strict_types=1);

namespace Quill;

use Exception;
use Predis\Client;
use Quill\Config\Constants;
use Quill\Database\CachedConnection;
use Quill\Database\ConnectionFactory;
use Quill\Exception\ConfigurationException;
use Quill\Exception\HttpException;
use Quill\Exception\QuillRequestError;
use Quill\Helpers\ErrorReporter;
use Quill\Helpers\PivotTemplateHelper;
use Quill\Helpers\QueryHelper;
use Quill\Helpers\TenantHelper;
use Quill\Helpers\TypeConverter;
use Quill\Http\HttpClient;
use Quill\Models\Filter;
use stdClass;
use Throwable;

class Quill
{
    private readonly CachedConnection $targetConnection;
    private readonly string $baseUrl;
    private readonly string $authorization;
    private readonly string $privateKey;
    private readonly ?string $connectionString;

    public const SINGLE_TENANT = 'QUILL_SINGLE_TENANT';
    public const ALL_TENANTS = 'QUILL_ALL_TENANTS';

    /**
     * Metadata-server tasks whose responses may be served from Redis (quill:post:<task>:<sha256(payload)>).
     * These are pure data reads; everything else -- writes, listings (dashboard, ...),
     * sessions and AI -- always hits the network. Entries are tagged with the report / dashboard they were
     * resolved for (see postCacheTags) so a write to that report or dashboard drops them (see WRITE_TASKS);
     * environment holds every dashboard's sections, so it is tagged by client and any write drops it.
     * The SQL results underneath stay in the SQL-text-keyed cache and are reused while the SQL is unchanged.
     */
    private const array CACHEABLE_TASKS = [
        'environment',
        'report',
        'pivot-template',
        'filter-options',
        'query',
        'query-view',
        'test-view',
        'report-builder-query',
        'report-builder-unique-values',
        'report-builder-counts',
        'report-builder-date-ranges',
        'report-builder-state',
        'report-name',
        'sqlify',
        'astify',
        'referenced-tables-map',
    ];

    /**
     * Metadata-server tasks that modify a saved report or dashboard. After one of these is posted, every
     * cached quill:post:* entry tagged with the same report / dashboard (postCacheTags of the write payload)
     * is deleted, so the next read refetches the updated definition instead of serving the pre-save copy.
     */
    private const array WRITE_TASKS = [
        'create',
        'create-report',
        'create-alert',
        'delete',
        'edit-dashboard',
        'set-section-order',
        'delete-dashboard',
        'add-from-template',
    ];

    /**
     * Tasks backed by an LLM on the metadata server. The server answers only once
     * the model produces output, so these are never timed. Same set as Node.
     */
    private const array AI_TASKS = [
        'ai',
        'chat',
        'agent',
        'agent-chat',
        'ai-from-client-schema',
        'sqlviewai',
        'pivotai',
        'sql-generator',
        'magic',
        'magic-edit',
    ];

    private const int METADATA_TIMEOUT_SECONDS = 120;

    /**
     * @param array|null $cache Optional Redis cache config (node-style keys):
     *   ['cacheType' => 'redis'|'rediss', 'host' => ..., 'port' => ..., 'username' => ..., 'password' => ..., 'ttl' => seconds]
     */
    public function __construct(string $privateKey, string $databaseType, ?string $databaseConnectionString = null, ?array $databaseConfig = null, ?string $metadataServerURL = null, ?array $cache = null)
    {
        if (!$privateKey) {
            throw new ConfigurationException('Private key is required');
        }

        if (!$databaseType) {
            throw new ConfigurationException('Database type is required');
        }

        if (!$databaseConnectionString && !$databaseConfig) {
            throw new ConfigurationException('You must provide either DatabaseConnectionString or DatabaseConfig');
        }

        $this->baseUrl = $metadataServerURL ?: Constants::host();
        $this->privateKey = $privateKey;
        $this->authorization = "Bearer {$privateKey}";
        // The process connection. A client created during onboarding does not
        // have this stored yet, and BigQuery schema lookup needs it.
        $this->connectionString = $databaseConnectionString;

        $credentials = $databaseConfig ?: $this->formatDatabaseConfig($databaseType, $databaseConnectionString);

        $this->targetConnection = new CachedConnection($databaseType, $credentials, $cache);
    }

    public function close(): void
    {
        if (isset($this->targetConnection)) {
            $this->targetConnection->close();
        }
    }

    public function __destruct()
    {
        $this->close();
    }

    /**
     * Mint a short-lived, signed client token for the browser.
     *
     * `$tenants` is a list of `['tenantField' => string, 'tenantIds' => array]`,
     * the same shape the React SDK's `tenants` prop takes. The server validates
     * it against the client's tenant configuration (one tenantField per token,
     * ids coerced to the field's type, no reserved sentinels). A database-level
     * tenant scopes to `QUILL_SINGLE_TENANT`.
     *
     * `$flags` is optional: a list of flag names, or of
     * `['tenantField' => string, 'flags' => string[]]`.
     *
     * `$expiration` is a future Unix millisecond timestamp.
     *
     * @param string $publicKey The environment's public key.
     * @param list<array{tenantField: string, tenantIds: list<string|int>}> $tenants
     * @param list<string>|list<array{tenantField: string, flags: list<string>}>|null $flags
     */
    public function generateClientToken(string $publicKey, array $tenants, int $expiration, ?array $flags = null): string
    {
        $failure = static fn(string $origin, mixed $err): QuillRequestError => ErrorReporter::request($origin, 'generate-client-token', $err);
        if ($expiration <= (int) (microtime(true) * 1000)) {
            throw $failure('sdk', 'expiration must be a future millisecond timestamp');
        }
        if ($tenants === []) {
            throw $failure('sdk', 'tenants must be a non-empty list of { tenantField, tenantIds }');
        }
        if ($flags !== null && $flags === []) {
            throw $failure('sdk', 'flags must be a non-empty list when given');
        }

        $claims = [
            'clientId' => $publicKey,
            'tenants' => $tenants,
            'expiration' => $expiration,
            'adminEnabled' => true,
        ];
        if ($flags !== null) {
            $claims['flags'] = $flags;
        }
        $body = json_encode($claims, JSON_THROW_ON_ERROR);
        try {
            $response = HttpClient::request(
                'POST',
                $this->apiUrl('/sdk/generate-client-token'),
                [
                    'Content-Type' => 'application/json',
                    'Authorization' => 'Bearer ' . $this->privateKey,
                ],
                $body,
                timeout: self::METADATA_TIMEOUT_SECONDS,
            );
        } catch (HttpException $e) {
            throw $failure('metadata', $e);
        }
        $data = $response->json();
        $token = is_array($data) ? ($data['metadata']['token'] ?? null) : null;
        if (!$response->ok() || !is_string($token) || $token === '') {
            throw $failure('metadata', $response);
        }

        return $token;
    }

    public function query(array $params): array
    {
        $tenants = $params['tenants'] ?? null;
        $flags = $params['flags'] ?? null;
        $metadata = $params['metadata'] ?? [];
        $filters = $params['filters'] ?? null;
        // Fail closed: only a strict `true` from the caller grants admin. Anything
        // in `metadata` (browser-controlled) is overridden in the payloads below.
        $adminEnabled = ($params['adminEnabled'] ?? null) === true;

        $responseMetadata = [];

        try {
            if ($tenants === []) {
                throw new ConfigurationException('You may not pass an empty tenants array.');
            }
            if ($flags !== null && $flags === []) {
                throw new ConfigurationException('You may not pass an empty flags array.');
            }
            if (!isset($metadata['task'])) {
                throw new ConfigurationException('Missing task.');
            }
            if (!self::isValidTaskName($metadata['task'])) {
                throw new ConfigurationException('Invalid task.');
            }
            if (!empty($metadata['preQueries']) && !$adminEnabled) {
                throw new ConfigurationException('preQueries requires adminEnabled.');
            }

            $metadata['databaseType'] ??= null;

            $this->targetConnection->tenantIds = $tenants ? TenantHelper::extractTenantIds($tenants) : null;
            $overwriteCache = !empty($metadata['overwriteCache']);

            // Pivot queries: fetch the template, run the distinct-values query, hydrate, run.
            if ($metadata['task'] === 'pivot-template') {
                return $this->queryPivotTemplate($metadata, $tenants, $flags, $filters, $adminEnabled);
            }

            $tenantFlags = null;
            $flagTasks = ['dashboard', 'report', 'report-info', 'filter-options'];

            // Handle flag tasks
            if (
                in_array($metadata['task'], $flagTasks)
                && $tenants[0] !== 'QUILL_ALL_TENANTS'
                && $tenants[0] !== 'QUILL_SINGLE_TENANT'
            ) {
                $tenantFlagsCacheKey = $this->getTenantMappedFlagsCacheKey(
                    $metadata['clientId'] ?? null,
                    $tenants,
                    (string) ($metadata['reportId'] ?? ''),
                );
                $tenantFlags = $this->getTenantMappedFlagsFromCache($tenantFlagsCacheKey, $overwriteCache);
                if ($tenantFlags === null) {
                    $response = $this->postQuill('tenant-mapped-flags', [
                        'reportId' => $metadata['reportId'] ?? $metadata['dashboardItemId'] ?? null,
                        'dashboardName' => $metadata['name'] ?? null,
                        'clientId' => $metadata['clientId'] ?? null,
                        'tenants' => $tenants,
                        'flags' => $flags,
                        'adminEnabled' => $adminEnabled,
                    ], false);

                    if (isset($response['error'])) {
                        return [
                            'status' => 'error',
                            'error' => $response['error'],
                            'data' => $response['metadata'] ?? new stdClass(),
                        ];
                    }

                    $flagQueryResults = $this->runQueries(
                        $response['queries'],
                        $this->targetConnection->databaseType,
                        null,
                        null,
                        $overwriteCache,
                    );

                    $tenantFlags = array_map(function ($tenantField, int|string $index) use ($flagQueryResults): array {
                        $uniqueFlags = array_unique(array_map(fn(array $row) => $row['quill_flag'], $flagQueryResults['queryResults'][$index]['rows']));

                        return [
                            'tenantField' => $tenantField,
                            'flags' => array_values($uniqueFlags),
                        ];
                    }, $response['metadata']['queryOrder'], array_keys($response['metadata']['queryOrder']));
                    $this->setTenantMappedFlagsCache($tenantFlagsCacheKey, $tenantFlags);
                }
            } elseif ($tenants[0] === 'QUILL_SINGLE_TENANT' && $flags) {
                // node: object flags get wrapped under SINGLE_TENANT, string flags pass through
                if (is_array($flags[0] ?? null)) {
                    $tenantFlags = [[
                        'tenantField' => 'QUILL_SINGLE_TENANT',
                        'flags' => $flags,
                    ]];
                } else {
                    $tenantFlags = $flags;
                }
            }

            $preQueryResults = isset($metadata['preQueries'])
                ? $this->runQueries(
                    $metadata['preQueries'],
                    $this->targetConnection->databaseType,
                    $metadata['databaseType'],
                    $metadata['runQueryConfig'] ?? null,
                    $overwriteCache,
                )
                : [];

            if (isset($metadata['runQueryConfig']['overridePost']) && $metadata['runQueryConfig']['overridePost']) {
                return [
                    'data' => $preQueryResults,
                    'status' => 'success',
                ];
            }

            $payload = array_merge(
                $metadata,
                [
                    'sdkFilters' => $this->sdkFilters($filters),
                    'tenants' => $tenants,
                    'flags' => $tenantFlags,
                    'viewQuery' => $metadata['preQueries'][0] ?? null,
                ],
            );
            // node only posts the columns of the preQueries (not the whole result) and adminEnabled
            if (!empty($metadata['runQueryConfig']['getColumns']) && isset($preQueryResults['columns'])) {
                $payload['preQueryResultsColumns'] = $preQueryResults['columns'];
            }
            $payload['adminEnabled'] = $adminEnabled;
            if (($metadata['task'] ?? null) === 'create-client' && empty($payload['databaseType'])) {
                $payload['databaseType'] = $this->targetConnection->databaseType;
            }
            // Schema SQL runs on this process's connection. Onboarding defaults
            // the form to PostgreSQL, which would skip the lookup on every other engine.
            $databaseType = $metadata['databaseType'] ?? null;
            if (in_array($metadata['task'] ?? null, ['get-schema-names', 'get-tables-by-schemas', 'get-schema-table-columns'], true)) {
                $databaseType = $this->targetConnection->databaseType;
                $payload['databaseType'] = $databaseType;
            }
            if (($metadata['task'] ?? null) === 'get-schema-names' && $this->connectionString) {
                $payload['databaseConnectionString'] = $this->connectionString;
            }
            $this->applyEngineDatabaseType($payload, $this->targetConnection->databaseType);
            if (!empty($payload['databaseType'])) {
                $databaseType = $payload['databaseType'];
            }
            $response = $this->postQuill($metadata['task'], $payload);

            if (isset($response['error'])) {
                return ['status' => 'error', 'error' => $response['error'], 'data' => $response['metadata'] ?? new stdClass()];
            }

            if (isset($response['metadata'])) {
                $responseMetadata = $response['metadata'];
            }

            $response['queries'] ??= null;

            $results = $this->runQueries(
                $response['queries'],
                $this->targetConnection->databaseType,
                $databaseType,
                // an empty `runQueryConfig: {}` decodes to stdClass; runQueries needs ?array
                isset($responseMetadata['runQueryConfig']) ? (array) $responseMetadata['runQueryConfig'] : null,
                $overwriteCache,
            );

            if (isset($results['mappedArray']) && isset($responseMetadata['runQueryConfig']['arrayToMap'])) {
                $arrayToMap = $responseMetadata['runQueryConfig']['arrayToMap'];
                foreach ($results['mappedArray'] as $index => $array) {
                    $responseMetadata[$arrayToMap['arrayName']][$index][$arrayToMap['field']] = $array;
                }
                unset($results['mappedArray']);
            }

            if (isset($results['queryResults']) && count($results['queryResults']) === 1) {
                $queryResults = $results['queryResults'][0];
                if (isset($queryResults['rows'])) {
                    $responseMetadata['rows'] = $queryResults['rows'];
                }
                if (isset($queryResults['fields'])) {
                    $responseMetadata['fields'] = $queryResults['fields'];
                }
            }

            return $this->result($responseMetadata, $results);
        } catch (Throwable $e) {
            $failure = ErrorReporter::request('sdk', 'query', $e);
            // Only an answer from the database says the view's SQL is broken.
            if (($metadata['task'] ?? null) === 'update-view' && ErrorReporter::originOf($failure->origin) !== 'sdk' && !$failure->unreachable) {
                // Best effort like node; its failure must not change the returned error.
                try {
                    $sent = HttpClient::json('POST', $this->apiUrl('/sdk/set-broken-view'), [
                        'table' => $metadata['name'] ?? null,
                        'clientId' => $metadata['clientId'] ?? null,
                        'error' => $failure->publicMessage,
                        'adminEnabled' => $adminEnabled,
                    ], ['Authorization' => $this->authorization], timeout: 120);
                    if (!$sent->ok()) {
                        ErrorReporter::background('metadata', 'set-broken-view', $sent);
                    }
                } catch (Throwable $e) {
                    ErrorReporter::background('metadata', 'set-broken-view', $e);
                }
            }
            return [
                'status' => 'error',
                'error' => $failure->publicMessage,
                'data' => $responseMetadata ?: new stdClass(),
            ];
        }
    }

    /** The result of a call that ran its queries. An engine mismatch ran no SQL, so that call failed. */
    private function result(array $data, array $queries): array
    {
        $result = ['data' => $data ?: new stdClass(), 'queries' => $queries, 'status' => 'success'];
        if (!empty($queries['dbMismatched'])) {
            $result['status'] = 'error';
            $result['error'] = ErrorReporter::request('sdk', 'query', "Query database type does not match the connected database (connected: {$queries['backendDatabaseType']}).")->publicMessage;
        }

        return $result;
    }

    /**
     * Handles the "pivot-template" task (mirrors node-sdk):
     *  1. POST /v1/sdk/pivot-template to get the template, config and helper queries
     *  2. run distinctValuesQuery against the customer database
     *  3. hydrate the template (and rowCountQuery) with the distinct values
     *  4. run the hydrated queries and attach rows/fields to the response metadata
     */
    private function queryPivotTemplate(array $metadata, ?array $tenants, $flags, ?array $filters, bool $adminEnabled): array
    {
        $payload = array_merge($metadata, [
            'sdkFilters' => $this->sdkFilters($filters),
            'tenants' => $tenants,
            'flags' => $flags,
            'adminEnabled' => $adminEnabled,
        ]);
        // json_decode(..., true) turns the frontend's `additionalProcessing: {}` into [],
        // which json_encode re-emits as a JSON array and the pivot-template endpoint rejects.
        if (isset($payload['additionalProcessing']) && $payload['additionalProcessing'] === []) {
            $payload['additionalProcessing'] = new stdClass();
        }

        $response = $this->postQuill('pivot-template', $payload);
        if (isset($response['error'])) {
            return [
                'status' => 'error',
                'error' => $response['error'],
                'data' => $response['metadata'] ?? new stdClass(),
            ];
        }

        $responseMetadata = is_array($response['metadata'] ?? null) ? $response['metadata'] : [];
        $template = $responseMetadata['template'] ?? '';
        $config = is_array($responseMetadata['config'] ?? null) ? $responseMetadata['config'] : [];
        $distinctValuesQuery = $responseMetadata['distinctValuesQuery'] ?? null;
        $rowCountQuery = $responseMetadata['rowCountQuery'] ?? null;

        // Step 2: distinct values for the pivot columns
        $distinctValues = [];
        if ($distinctValuesQuery) {
            $distinctResults = $this->runQueries([$distinctValuesQuery], $this->targetConnection->databaseType);
            $distinctValues = PivotTemplateHelper::parseDistinctValues(
                $distinctResults['queryResults'][0] ?? null,
                $config['databaseType'] ?? $this->targetConnection->databaseType,
            );
        }

        // Step 3: hydrate
        $queriesToRun = [PivotTemplateHelper::hydratePivotTemplate($template, $distinctValues, $config)];
        if ($rowCountQuery) {
            $queriesToRun[] = PivotTemplateHelper::hydratePivotTemplate($rowCountQuery, $distinctValues, $config);
        }

        // Step 4: run the pivot query (and optional row count query)
        $results = $this->runQueries(
            $queriesToRun,
            $this->targetConnection->databaseType,
            $metadata['databaseType'],
            isset($responseMetadata['runQueryConfig']) && is_array($responseMetadata['runQueryConfig'])
                ? $responseMetadata['runQueryConfig']
                : null,
        );

        if (isset($results['queryResults'][0])) {
            $queryResults = $results['queryResults'][0];
            if (isset($queryResults['rows'])) {
                $responseMetadata['rows'] = $queryResults['rows'];
            }
            if (isset($queryResults['fields'])) {
                $responseMetadata['fields'] = $queryResults['fields'];
            }
        }

        // Remove internal SDK fields before returning to the frontend
        unset($responseMetadata['template'], $responseMetadata['distinctValuesQuery'], $responseMetadata['rowCountQuery']);

        return $this->result($responseMetadata, $results);
    }

    private function runQueries(?array $queries, string $pkDatabaseType, ?string $databaseType = null, ?array $runQueryConfig = null, bool $overwriteCache = false): array
    {
        $results = [];
        if ($queries === null) {
            return array_merge($results, ['queryResults' => []]);
        }
        if ($databaseType && $this->engineOf($databaseType) !== $this->engineOf($pkDatabaseType)) {
            return [
                'dbMismatched' => true,
                'backendDatabaseType' => $pkDatabaseType,
                'queryResults' => [],
            ];
        }
        if (isset($runQueryConfig['arrayToMap']) && $runQueryConfig['arrayToMap']) {
            $mappedArray = QueryHelper::mapQueries($queries, $this->targetConnection, $overwriteCache);
            return array_merge($results, ['queryResults' => [], 'mappedArray' => $mappedArray]);
        }
        if (isset($runQueryConfig['getColumns']) && $runQueryConfig['getColumns']) {
            $queryResult = $this->targetConnection->query(
                $this->applyLimit($queries[0], 1000),
                $overwriteCache,
            );
            return ['columns' => $this->columnsFromFields($queryResult['fields'] ?? [])];
        }
        if (isset($runQueryConfig['getColumnsForSchema']) && $runQueryConfig['getColumnsForSchema']) {
            $queryResults = array_map(function (array $table) use ($runQueryConfig, $overwriteCache): array {
                if (empty($table['viewQuery']) || (!$table['isSelectStar'] && empty($table['customFieldInfo']))) {
                    return $table;
                }
                $limitedViewQuery = isset($runQueryConfig['limitBy'])
                    ? $this->applyLimit($table['viewQuery'], $runQueryConfig['limitBy'])
                    : $table['viewQuery'];
                try {
                    $queryResult = $this->targetConnection->query(
                        $limitedViewQuery,
                        $overwriteCache,
                    );
                    return array_merge($table, ['columns' => $this->columnsFromFields($queryResult['fields']), 'rows' => $queryResult['rows']]);
                } catch (Exception $e) {
                    return array_merge($table, ['error' => ErrorReporter::request('sdk', 'query', $e)->publicMessage]);
                }
            }, $queries);
            $results = array_merge($results, ['queryResults' => $queryResults]);
            if (isset($runQueryConfig['fieldsToRemove'])) {
                $results['queryResults'] = array_map(function (array $table) use ($runQueryConfig): array {
                    $removedColumns = array_values(array_filter($table['columns'] ?? [], fn(array $column): bool => !in_array($column['name'], $runQueryConfig['fieldsToRemove'])));
                    return array_merge($table, ['columns' => $removedColumns]);
                }, $queryResults);
            }
        } elseif (isset($runQueryConfig['runIndividualQueries']) && $runQueryConfig['runIndividualQueries']) {
            // so that one query doesn't fail the whole thing
            // the only reason this isn't the default behavior is for backwards compatibility
            $queryResults = [];
            foreach ($queries as $query) {
                try {
                    $runQuery = $query;
                    if (isset($runQueryConfig['limitBy'])) {
                        $runQuery = $this->applyLimit($query, $runQueryConfig['limitBy']);
                    }
                    $queryResult = $this->targetConnection->query($runQuery, $overwriteCache);
                    $queryResults[] = $queryResult;
                } catch (Exception $e) {
                    $queryResults[] = [
                        'query' => $query,
                        'error' => ErrorReporter::request('sdk', 'query', $e)->publicMessage,
                    ];
                }
            }
            $results['queryResults'] = $queryResults;
        } elseif (isset($runQueryConfig['getTables']) && $runQueryConfig['getTables']) {
            try {
                $queryResult = $this->targetConnection->pool->getTablesBySchema(
                    $runQueryConfig['schemaNames'] ?? $runQueryConfig['schema'],
                );
                return $this->targetConnection->pool->getColumnInfoBySchema(
                    $runQueryConfig['schema'],
                    $queryResult,
                );
            } catch (Throwable $e) {
                throw ErrorReporter::request(ErrorReporter::originOf($pkDatabaseType), 'schema:lookup', $e);
            }
        } else {
            if (isset($runQueryConfig['limitThousand']) && $runQueryConfig['limitThousand']) {
                $queries = array_map(fn($query) => $this->applyLimit($query, 1000), $queries);
            } elseif (isset($runQueryConfig['limitBy'])) {
                $queries = array_map(fn($query) => $this->applyLimit($query, $runQueryConfig['limitBy']), $queries);
            }

            $queryResults = array_map(fn(string $query): array => $this->targetConnection->query($query, $overwriteCache), $queries);

            $results = array_merge($results, ['queryResults' => $queryResults]);
            if (isset($runQueryConfig['fieldsToRemove'])) {
                $results['queryResults'] = array_map(fn(array $queryResult): array => QueryHelper::removeFields($queryResult, $runQueryConfig['fieldsToRemove']), $queryResults);
            }
            if (isset($runQueryConfig['convertDatatypes']) && $runQueryConfig['convertDatatypes']) {
                $results['queryResults'] = array_map(fn(array $result): array => [
                    'fields' => array_map(fn(array $field): array => [
                        'dataTypeID' => $field['dataTypeID'],
                        'fieldType' => TypeConverter::convertTypeToPostgres($field['dataTypeID']),
                        'isVisible' => true,
                        'field' => $field['name'],
                        'displayName' => $field['name'],
                        'name' => $field['name'],
                    ], $result['fields']),
                    'rows' => $result['rows'],
                ], $results['queryResults']);
            }
        }
        return $results;
    }

    /**
     * Mirrors node: tenant-mapped-flags:<clientId>:<reportId>:<normalized tenants JSON>.
     * Returns null when the tenants are not object-shaped (nothing to cache).
     */
    private function getTenantMappedFlagsCacheKey($clientId, $tenants, string $reportId): ?string
    {
        if (empty($clientId) || !is_array($tenants) || $tenants === [] || !is_array($tenants[0])) {
            return null;
        }
        $normalized = [];
        foreach ($tenants as $tenant) {
            if (!is_array($tenant)) {
                return null;
            }
            $ids = array_values((array) ($tenant['tenantIds'] ?? []));
            usort($ids, fn($a, $b): int => strcmp((string) $a, (string) $b));
            $normalized[] = ['tenantField' => $tenant['tenantField'] ?? null, 'tenantIds' => $ids];
        }
        usort($normalized, fn(array $a, array $b): int => strcmp((string) $a['tenantField'], (string) $b['tenantField']));
        return "tenant-mapped-flags:{$clientId}:{$reportId}:" . json_encode($normalized, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE);
    }

    private function getTenantMappedFlagsFromCache(?string $cacheKey, bool $overwriteCache): ?array
    {
        if ($overwriteCache || $cacheKey === null || !$this->targetConnection->cache instanceof Client) {
            return null;
        }
        $cached = $this->targetConnection->getCachedValue($cacheKey);
        if ($cached === null) {
            return null;
        }
        $parsed = json_decode($cached, true);
        $valid = is_array($parsed);
        if ($valid) {
            foreach ($parsed as $item) {
                if (!is_array($item) || !is_string($item['tenantField'] ?? null) || !is_array($item['flags'] ?? null)) {
                    $valid = false;
                    break;
                }
            }
        }
        if (!$valid) {
            $this->targetConnection->deleteCachedValue($cacheKey);
            return null;
        }
        return $parsed;
    }

    private function setTenantMappedFlagsCache(?string $cacheKey, array $tenantFlags): void
    {
        if ($cacheKey === null || !$this->targetConnection->cache instanceof Client) {
            return;
        }
        $encoded = json_encode($tenantFlags);
        if ($encoded !== false) {
            $this->targetConnection->setCachedValue($cacheKey, $encoded);
        }
    }

    /**
     * Posts to the metadata server. When $useCache is true and a cache is configured, the response is
     * cached under quill:post:<path>:<sha256(payload sans overwriteCache and draftSessionId)>.
     */
    /**
     * Tags identifying which saved report(s) / dashboard(s) a metadata-server payload refers to, scoped
     * to the client (the hosted engine shares one Redis across every client, and dashboard names are only
     * unique per client): <clientId>:report:<id> for reportId / dashboardItemId / id, and
     * <clientId>:dashboard:<name> for dashboardName / newDashboardName (or `name`, which is the dashboard
     * name on dashboard tasks, when no dashboardName is present), plus <clientId>:environment on the
     * environment read and on every write. Reads are indexed under these tags; writes invalidate them.
     *
     * @param array<string, mixed> $payload
     * @return string[]
     */
    private function postCacheTags(string $path, array $payload): array
    {
        $clientId = is_string($payload['clientId'] ?? null) ? $payload['clientId'] : '';
        $tags = [];
        if ($path === 'environment' || in_array($path, self::WRITE_TASKS, true)) {
            $tags[] = $clientId . ':environment';
        }
        $dashboardFields = ['dashboardName', 'newDashboardName'];
        if (!is_string($payload['dashboardName'] ?? null) || $payload['dashboardName'] === '') {
            $dashboardFields[] = 'name';
        }
        foreach (['report' => ['reportId', 'dashboardItemId', 'id'], 'dashboard' => $dashboardFields] as $kind => $fields) {
            foreach ($fields as $field) {
                $value = $payload[$field] ?? null;
                if (is_string($value) && $value !== '') {
                    $tags[] = $clientId . ':' . $kind . ':' . $value;
                }
            }
        }
        return array_values(array_unique($tags));
    }

    /**
     * `task` is interpolated into the request path and comes from the browser;
     * restrict it to one path segment so the private key cannot be sent elsewhere.
     */
    private static function isValidTaskName(mixed $task): bool
    {
        return is_string($task) && preg_match('/^[a-z0-9-]+$/D', $task) === 1;
    }

    private static function payloadString(array $payload, string $key): ?string
    {
        $value = $payload[$key] ?? null;
        return is_string($value) && $value !== '' ? $value : null;
    }

    /**
     * Posts /v1/sdk/record-usage without reading the response. An environment load
     * counts as a dashboard view, including when the response is served from cache.
     *
     * @param array<string, mixed> $payload
     */
    private function recordUsage(string $path, array $payload): void
    {
        $clientId = self::payloadString($payload, 'clientId');
        if ($clientId === null) {
            return;
        }
        $body = ['clientId' => $clientId, 'scope' => 'dashboard'];
        if ($path === 'report' || $path === 'pivot-template') {
            $reportId = self::payloadString($payload, 'reportId')
                ?? self::payloadString($payload, 'dashboardItemId');
            if ($reportId === null) {
                return;
            }
            $body['scope'] = 'report';
            $body['reportId'] = $reportId;
            $body['requestType'] = $path;
        } elseif ($path !== 'environment') {
            return;
        }
        $json = json_encode($body);
        if ($json === false) {
            return;
        }
        $this->postUsage($json);
    }

    // Writes the request and closes without reading the response, so a slow
    // usage call cannot stall the query.
    private function postUsage(string $json): void
    {
        $parts = parse_url($this->baseUrl);
        if (!is_array($parts) || !isset($parts['host'])) {
            return;
        }
        $scheme = $parts['scheme'] ?? 'http';
        $host = $parts['host'];
        $port = $parts['port'] ?? ($scheme === 'https' ? 443 : 80);
        $target = rtrim($parts['path'] ?? '', '/') . '/v1/sdk/record-usage';
        $transport = ($scheme === 'https' ? 'ssl://' : 'tcp://') . $host . ':' . $port;
        $socket = @stream_socket_client($transport, $errno, $errstr, 1);
        if ($socket === false) {
            return;
        }
        stream_set_timeout($socket, 1);
        $hostHeader = $host . (isset($parts['port']) ? ':' . $parts['port'] : '');
        $request = "POST {$target} HTTP/1.1\r\n"
            . "Host: {$hostHeader}\r\n"
            . "Authorization: {$this->authorization}\r\n"
            . "Content-Type: application/json\r\n"
            . 'Content-Length: ' . strlen($json) . "\r\n"
            . "Connection: Close\r\n\r\n"
            . $json;
        $written = 0;
        $length = strlen($request);
        while ($written < $length) {
            $sent = @fwrite($socket, substr($request, $written));
            if ($sent === false || $sent === 0) {
                break;
            }
            $written += $sent;
        }
        fclose($socket);
    }

    private function metadataTimeout(string $path): int
    {
        return in_array($path, self::AI_TASKS, true) ? 0 : self::METADATA_TIMEOUT_SECONDS;
    }

    private function postQuill(string $path, array $payload, bool $useCache = true): array
    {
        if (!self::isValidTaskName($path)) {
            throw new ConfigurationException('Invalid task.');
        }
        $this->recordUsage($path, $payload);
        // Build the full URL
        $url = $this->apiUrl('/sdk/' . $path);

        // Convert payload to JSON (if needed)
        $jsonPayload = json_encode($this->restoreEmptyObjects($payload));

        $hasCache = $this->targetConnection->cache instanceof Client;
        $canUseCache = $useCache && $hasCache && in_array($path, self::CACHEABLE_TASKS, true);
        $isWrite = $hasCache && in_array($path, self::WRITE_TASKS, true);
        $tags = ($canUseCache || $isWrite) ? $this->postCacheTags($path, $payload) : [];
        $cacheKey = null;
        if ($canUseCache) {
            $keyPayload = $payload;
            // A new draftSessionId arrives on every mount and no response depends on it.
            unset($keyPayload['overwriteCache'], $keyPayload['draftSessionId']);
            $cacheKey = 'quill:post:' . $path . ':' . hash('sha256', json_encode($this->restoreEmptyObjects($keyPayload)));
            if (empty($payload['overwriteCache'])) {
                $cached = $this->targetConnection->getCachedValue($cacheKey);
                if ($cached !== null) {
                    $cachedData = json_decode($cached, false);
                    if ($cachedData !== null) {
                        return $this->preserveEmptyObjectsInArray($cachedData);
                    }
                    $this->targetConnection->deleteCachedValue($cacheKey);
                }
            }
        }

        try {
            $response = HttpClient::request('POST', $url, ['Content-Type' => 'application/json', 'Authorization' => $this->authorization], $jsonPayload, timeout: $this->metadataTimeout($path));
        } catch (HttpException $e) {
            throw ErrorReporter::request('metadata', $path, $e);
        }

        $responseData = json_decode($response->body, false); // Decode as object first
        if (!$response->ok() || !is_object($responseData)) {
            throw ErrorReporter::request('metadata', $path, $response);
        }
        $responseData = (array) $this->preserveEmptyObjectsInArray($responseData);

        if ($isWrite) {
            // The write reached the server: drop every cached read of the report / dashboard it touched
            // so the next fetch sees the saved definition.
            $this->targetConnection->invalidateCachedTags($tags);
        }

        if (isset($responseData['error'])) {
            // The request failed: it is logged, and `error` is always a string.
            $responseData['error'] = ErrorReporter::request('metadata', $path, $response)->publicMessage;
        } elseif ($canUseCache && $cacheKey !== null) {
            $this->targetConnection->setCachedValue($cacheKey, $response->body);
            $this->targetConnection->tagCachedValue($cacheKey, $tags);
        }

        return $responseData;
    }


    // Keys whose value is a JSON object upstream; json_decode(..., true) turns an empty one into []
    // which json_encode would re-emit as a JSON array. List-valued keys (tenants, flags, columns, ...) are left alone.
    private const array OBJECT_KEYS = [
        'additionalProcessing', 'runQueryConfig', 'reportBuilderState', 'draft', 'referencedColumns',
        'pivot', 'config', 'processing', 'metadata',
    ];

    private function restoreEmptyObjects(array $data): array
    {
        foreach ($data as $key => $value) {
            if (is_array($value)) {
                $data[$key] = ($value === [] && is_string($key) && in_array($key, self::OBJECT_KEYS, true))
                    ? new stdClass()
                    : $this->restoreEmptyObjects($value);
            }
        }
        return $data;
    }

    /**
     * Node's `filters?.map(convertCustomFilter)`: Filter objects are validated and gain their fieldType;
     * already-shaped arrays pass through untouched.
     *
     * @param array<int, Filter|array<string, mixed>>|null $filters
     * @return array<int, array<string, mixed>>
     */
    private function sdkFilters(?array $filters): array
    {
        return array_map(
            static fn(Filter|array $filter): array => $filter instanceof Filter ? $filter->toBaseFilter()->toArray() : $filter,
            $filters ?? [],
        );
    }

    /** Frontend column descriptors for a result's fields (getColumns / getColumnsForSchema). */
    private function columnsFromFields(array $fields): array
    {
        return array_map(static fn(array $field): array => [
            'fieldType' => TypeConverter::convertTypeToPostgres($field['dataTypeID']),
            'name' => $field['name'],
            'displayName' => $field['name'],
            'isVisible' => true,
            'field' => $field['name'],
        ], $fields);
    }

    /** json_decode(false) tree → arrays, keeping empty objects as stdClass so they re-encode as `{}`. */
    private function preserveEmptyObjectsInArray(mixed $data): mixed
    {
        if (is_object($data)) {
            $data = (array) $data;

            return $data === [] ? new stdClass() : array_map($this->preserveEmptyObjectsInArray(...), $data);
        }
        if (is_array($data)) {
            return array_map($this->preserveEmptyObjectsInArray(...), $data);
        }

        return $data;
    }

    private function isDefaultDatabaseType($databaseType): bool
    {
        $value = strtolower(trim((string) $databaseType));

        return $value === '' || $value === 'postgres' || $value === 'postgresql';
    }

    /** "Postgres" and "PostgreSQL" name one engine. A client record stores either. */
    private function engineOf(string $databaseType): string
    {
        $value = strtolower($databaseType);

        return $value === 'postgres' ? 'postgresql' : $value;
    }

    private function applyEngineDatabaseType(array &$payload, $engine): void
    {
        if ($this->isDefaultDatabaseType($engine)) {
            return;
        }
        if ($this->isDefaultDatabaseType($payload['databaseType'] ?? null)) {
            $payload['databaseType'] = $engine;
        }
        if (
            isset($payload['client'])
            && is_array($payload['client'])
            && $this->isDefaultDatabaseType($payload['client']['databaseType'] ?? null)
        ) {
            $payload['client']['databaseType'] = $engine;
        }
    }

    public function applyLimit($query, $limit)
    {
        // mirrors node's applyLimit (always appends; strips the first ';')
        if (stripos($this->targetConnection->databaseType, 'mssql') !== false) {
            if (preg_match('/SELECT TOP \\d+/i', $query)) {
                return $query;
            }
            return preg_replace('/select/i', 'SELECT TOP ' . $limit, $query, 1);
        }
        return preg_replace('/;/', '', $query, 1) . ' limit ' . $limit;
    }

    private function formatDatabaseConfig(string $databaseType, string $connectionString): array
    {
        return ConnectionFactory::formatConfig($databaseType, $connectionString);
    }

    /** The metadata server URL is the origin. Every request is under /v1. */
    private function apiUrl(string $path): string
    {
        $suffix = str_starts_with($path, '/') ? $path : '/' . $path;

        return $this->baseUrl . '/v1' . $suffix;
    }
}
