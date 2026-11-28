<?php

namespace Arttecs\Murmur\Server\Relay;

/**
 * Remember a bounded set of keys in least-recently-used order.
 *
 * @internal
 */
class RecentKeys
{
    /** @var array<string, float> Deadline for each key, in monotonic seconds. */
    protected array $entries = [];

    /**
     * Set the maximum number of keys to retain.
     *
     * @param  int  $capacity  Maximum table size.
     */
    public function __construct(protected int $capacity = 10000) {}

    /** Check and refresh a live key's position. */
    public function has(string $key, float $now): bool
    {
        $deadline = $this->entries[$key] ?? 0.0;
        unset($this->entries[$key]);
        if ($deadline <= $now) {
            return false;
        }

        $this->entries[$key] = $deadline;

        return true;
    }

    /** Remember a key until its deadline, evicting the least recently used key. */
    public function remember(string $key, float $deadline = INF): void
    {
        unset($this->entries[$key]);
        $this->entries[$key] = $deadline;
        if (count($this->entries) > $this->capacity) {
            unset($this->entries[array_key_first($this->entries)]);
        }
    }
}
