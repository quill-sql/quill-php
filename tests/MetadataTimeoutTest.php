<?php

declare(strict_types=1);

namespace Quill\Tests;

use PHPUnit\Framework\TestCase;
use Quill\Quill;
use ReflectionClass;
use ReflectionMethod;

class MetadataTimeoutTest extends TestCase
{
    public function testMetadataTimeoutLeavesAiTasksOpen(): void
    {
        $quill = (new ReflectionClass(Quill::class))->newInstanceWithoutConstructor();
        $timeout = new ReflectionMethod(Quill::class, 'metadataTimeout');
        $this->assertSame(120, $timeout->invoke($quill, 'report'));
        $this->assertSame(120, $timeout->invoke($quill, 'environment'));
        foreach ([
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
        ] as $task) {
            $this->assertSame(0, $timeout->invoke($quill, $task), $task);
        }
    }
}
