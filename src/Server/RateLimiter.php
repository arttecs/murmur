<?php

namespace Arttecs\Murmur\Server;

/**
 * Keep a bounded set of per-key token buckets in access order.
 *
 * @internal
 */
class RateLimiter
{
    /** Bucket balance and update time for each key. */
    protected array $buckets = [];

    /**
     * Configure the burst and refill rate and maximum tracked keys.
     */
    public function __construct(
        /** Tokens refilled per minute and maximum burst size. */
        protected int $perMinute,
        /** Maximum tracked keys. */
        protected int $capacity = 10000,
    ) {}

    /**
     * Consume a token or return the delay in whole seconds.
     */
    public function attempt(string $key, float $now): ?int
    {
        [$tokens, $updated] = $this->buckets[$key] ?? [$this->perMinute, $now];
        $rate = $this->perMinute / 60;
        $tokens = min($this->perMinute, $tokens + max(0, $now - $updated) * $rate);
        $allowed = $tokens >= 1;
        unset($this->buckets[$key]);
        $this->buckets[$key] = [$allowed ? $tokens - 1 : $tokens, max($updated, $now)];

        if (count($this->buckets) > $this->capacity) {
            unset($this->buckets[array_key_first($this->buckets)]);
        }

        return $allowed ? null : max(1, (int) ceil((1 - $tokens) / $rate));
    }

    /**
     * Drop the bucket for a closed connection.
     */
    public function forget(string $key): void
    {
        unset($this->buckets[$key]);
    }
}
