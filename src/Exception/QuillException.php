<?php

declare(strict_types=1);

namespace Quill\Exception;

use Throwable;

/** Marker for every exception the SDK raises; catch this to handle any of them. */
interface QuillException extends Throwable {}
