<?php

declare(strict_types=1);

namespace Quill\Helpers;

class QueryHelper
{
    public static function removeFields(array $queryResults, array $fieldsToRemove): array
    {
        $result = [];

        // Handle 'fields' key if it exists
        if (isset($queryResults['fields'])) {
            $result['fields'] = array_values(array_filter($queryResults['fields'], fn(array $field): bool => !in_array($field['name'], $fieldsToRemove)));
        }

        // Handle 'rows' key if it exists
        if (isset($queryResults['rows'])) {
            $firstRow = reset($queryResults['rows']);
            $removesColumn = isset($queryResults['fields']) && count($result['fields']) < count($queryResults['fields']);
            if (!$removesColumn && is_array($firstRow)) {
                foreach ($fieldsToRemove as $field) {
                    // quill-server can send null when a client has no customer field
                    if ($field !== null && array_key_exists($field, $firstRow)) {
                        $removesColumn = true;
                        break;
                    }
                }
            }
            $result['rows'] = $removesColumn ? array_map(function (array $row) use ($fieldsToRemove): array {
                foreach ($fieldsToRemove as $field) {
                    unset($row[$field]);
                }
                return $row;
            }, $queryResults['rows']) : $queryResults['rows'];
        }

        return $result;
    }

    public static function mapQueries(array $queries, $targetConnection, bool $overwriteCache = false): array
    {
        $mappedArray = [];
        $counter = count($queries);
        for ($i = 0; $i < $counter; $i++) {
            $queryResult = $targetConnection->query($queries[$i], $overwriteCache);
            $mappedArray[] = $queryResult['rows'];
        }
        return $mappedArray;
    }
}
