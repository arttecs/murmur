<?php

namespace Arttecs\Murmur\Server\Presence;

use Arttecs\Murmur\Server\Auth\Member;
use React\Promise\PromiseInterface;

/**
 * Store presence entries and append their membership transitions.
 *
 * @internal
 */
interface PresenceStore
{
    /** @return PromiseInterface<PresenceSnapshot|PresenceFailure> */
    public function join(string $topic, string $entry, Member $member): PromiseInterface;

    /** @return PromiseInterface<void> */
    public function leave(string $topic, string $entry): PromiseInterface;

    /** @return PromiseInterface<string> */
    public function heartbeat(): PromiseInterface;

    /** @return PromiseInterface<bool> Whether more expired work remains. */
    public function reap(): PromiseInterface;

    /** @return PromiseInterface<void> */
    public function close(): PromiseInterface;
}
