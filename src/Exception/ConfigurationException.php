<?php

declare(strict_types=1);

namespace Quill\Exception;

use InvalidArgumentException;

/** Bad input from the integrator: connection strings, database type, required constructor arguments, filters. */
class ConfigurationException extends InvalidArgumentException implements QuillException {}
