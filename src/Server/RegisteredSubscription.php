<?php

namespace Arttecs\Murmur\Server;

use Arttecs\Murmur\Server\Auth\Member;
use Arttecs\Murmur\Server\Http\HeldConnection;

/**
 * Current subscription state for a live stream.
 *
 * @internal
 */
final readonly class RegisteredSubscription
{
    /**
     * @param  list<string>  $topics
     * @param  array<string, array{topic: string, expiry: int, member: ?Member}>  $coverage
     */
    public function __construct(
        public HeldConnection $connection,
        public array $topics,
        public array $coverage,
        public int $rev,
        public SubscriptionExpiry $expiry,
    ) {}
}
