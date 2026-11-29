<?php

namespace Arttecs\Murmur\Server;

use Closure;

/**
 * Share a listener across connections that supply themselves at close.
 *
 * @internal
 */
final readonly class ConnectionCloseListener
{
    /** @param  Closure(string, Connection): void  $listen */
    public function __construct(private Closure $listen) {}

    public function __invoke(string $reason, Connection $connection): void
    {
        ($this->listen)($reason, $connection);
    }
}
