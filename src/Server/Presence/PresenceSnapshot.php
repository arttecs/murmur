<?php

namespace Arttecs\Murmur\Server\Presence;

use Arttecs\Murmur\Server\Auth\Member;
use Arttecs\Murmur\Server\EventId;

/**
 * Current members and the position through which their changes are reflected.
 *
 * @internal
 */
readonly class PresenceSnapshot
{
    /** @param list<Member> $members */
    public function __construct(public array $members, public ?EventId $position) {}
}
