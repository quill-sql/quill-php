<?php

declare(strict_types=1);

namespace Quill\Exception;

use RuntimeException;

/** A transport-level HTTP failure (DNS, TLS, timeout, unreadable response). */
class HttpException extends RuntimeException implements QuillException {}
