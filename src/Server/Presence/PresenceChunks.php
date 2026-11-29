<?php

namespace Arttecs\Murmur\Server\Presence;

/**
 * Immutable encoded frames shared by equivalent queued snapshots.
 *
 * @internal
 */
readonly class PresenceChunks
{
    public int $bytes;

    /** @param list<string> $frames */
    public function __construct(public array $frames)
    {
        $this->bytes = array_sum(array_map(strlen(...), $frames));
    }
}
