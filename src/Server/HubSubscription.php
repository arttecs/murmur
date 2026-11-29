<?php

namespace Arttecs\Murmur\Server;

/**
 * The topics and heartbeat position of an attached connection.
 *
 * @internal
 */
final readonly class HubSubscription
{
    /** @param  list<string>  $topics */
    public function __construct(
        public array $topics,
        public int $slice,
        public int|float|null $startedAt,
    ) {}
}
