<?php

namespace Arttecs\Murmur\Server\Presence;

use Arttecs\Murmur\Server\Auth\Member;
use Arttecs\Murmur\Server\Log\ReplicaEventLog;
use Arttecs\Murmur\Server\Process\WorkerBus;
use Arttecs\Murmur\Server\Process\WorkerProtocol;
use React\Promise\PromiseInterface;
use RuntimeException;

use function React\Promise\reject;
use function React\Promise\resolve;

/** @internal */
class WorkerPresenceStore implements PresenceStore
{
    /** Entries that may have been committed and still require a leave. */
    protected array $owned = [];

    /** Connect the worker store to its ordered replica. */
    public function __construct(
        protected WorkerBus $bus,
        protected ReplicaEventLog $log,
        protected int $memberBytes,
        protected int $maxMembers,
    ) {}

    /**
     * Request a snapshot and verify that its event position has been applied.
     *
     * A retry reply, like a timeout, keeps ownership because the join may have committed.
     * It reports a snapshot that a replica reset overtook, which the tracker requests again.
     */
    public function join(string $topic, string $entry, Member $member): PromiseInterface
    {
        $key = $topic."\0".$entry;
        $existing = isset($this->owned[$key]);
        $json = json_encode($member->claim($this->memberBytes), JSON_THROW_ON_ERROR);

        $this->owned[$key] = true;

        return $this->bus->presence(['type' => 'presence_join', 'topic' => $topic, 'entry' => $entry, 'data' => $json])
            ->then(function (array|false|null $reply) use ($key, $existing): PresenceSnapshot|PresenceFailure {
                if (($reply === null || ($reply['status'] ?? null) === 'unavailable') && ! $existing) {
                    unset($this->owned[$key]);
                }
                $status = $reply['status'] ?? null;
                if ($status === 'full') {
                    unset($this->owned[$key]);

                    return PresenceFailure::Full;
                }
                if ($status === 'retry') {
                    return PresenceFailure::Retry;
                }

                $position = WorkerProtocol::id($reply['position'] ?? null);
                $members = $reply['members'] ?? null;
                $applied = $this->log->position();
                if ($status !== 'joined' || $position === null || $applied === null || $applied->compare($position) < 0
                    || ! is_array($members) || ! array_is_list($members) || count($members) > $this->maxMembers) {
                    throw new RuntimeException('The Murmur worker did not receive an applied presence snapshot.');
                }

                return new PresenceSnapshot(array_map(fn ($json) => Member::fromJson($json, $this->memberBytes), $members), $position);
            });
    }

    /**
     * Release an owned entry through the supervisor.
     *
     * A retry reply replaces an acknowledgement that a replica reset overtook, so the leave was applied.
     */
    public function leave(string $topic, string $entry): PromiseInterface
    {
        $key = $topic."\0".$entry;
        if (! isset($this->owned[$key])) {
            return resolve(null);
        }

        return $this->bus->presence(['type' => 'presence_leave', 'topic' => $topic, 'entry' => $entry])
            ->then(function (array|false|null $reply) use ($key): void {
                if (! in_array($reply['status'] ?? null, ['left', 'retry'], true)) {
                    throw new RuntimeException('The Murmur supervisor did not acknowledge the presence leave.');
                }
                unset($this->owned[$key]);
            });
    }

    /** The channel is the lease. Replica gaps trigger tracker refresh directly. */
    public function heartbeat(): PromiseInterface
    {
        return $this->bus->connected() ? resolve('worker-channel') : reject(new RuntimeException('The Murmur worker channel closed.'));
    }

    /** The supervisor reaps entries when their owning channel closes. */
    public function reap(): PromiseInterface
    {
        return resolve(false);
    }

    /** Release local bookkeeping when the store shuts down. */
    public function close(): PromiseInterface
    {
        $this->owned = [];

        return resolve(null);
    }
}
