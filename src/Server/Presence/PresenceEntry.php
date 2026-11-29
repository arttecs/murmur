<?php

namespace Arttecs\Murmur\Server\Presence;

use Arttecs\Murmur\Server\Auth\Member;
use Arttecs\Murmur\Server\Http\HeldConnection;
use React\EventLoop\TimerInterface;

/** @internal */
class PresenceEntry
{
    public bool $wanted = true;

    public ?Member $replacement = null;

    public ?string $failure = null;

    public int $staleSnapshots = 0;

    public bool $busy = false;

    public bool $joined = false;

    public bool $refresh = true;

    public bool $due = false;

    public bool $forgotten = false;

    public ?TimerInterface $timer = null;

    public float $backoff = 0.25;

    public function __construct(
        public readonly HeldConnection $connection,
        public readonly string $topic,
        public readonly string $entry,
        public readonly Member $member,
    ) {}
}
