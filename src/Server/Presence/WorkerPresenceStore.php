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
    public function __construct(
        protected WorkerBus $bus,
        protected ReplicaEventLog $log,
        protected int $memberBytes,
        protected int $maxMembers,
    ) {}

    public function join(string $topic, string $entry, Member $member): PromiseInterface
    {
        $json = json_encode($member->claim($this->memberBytes), JSON_THROW_ON_ERROR);

        return $this->bus->presence(['type' => 'presence_join', 'topic' => $topic, 'entry' => $entry, 'data' => $json])
            ->then(function (?array $reply): PresenceSnapshot|PresenceFailure {
                $status = $reply['status'] ?? null;
                if ($status === 'full') {
                    return PresenceFailure::Full;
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

    public function leave(string $topic, string $entry): PromiseInterface
    {
        return $this->bus->presence(['type' => 'presence_leave', 'topic' => $topic, 'entry' => $entry])
            ->then(static function (?array $reply): void {
                if (($reply['status'] ?? null) !== 'left') {
                    throw new RuntimeException('The Murmur supervisor did not acknowledge the presence leave.');
                }
            });
    }

    /** The channel is the lease. Replica gaps trigger tracker refresh directly. */
    public function heartbeat(): PromiseInterface
    {
        return $this->bus->connected() ? resolve('worker-channel') : reject(new RuntimeException('The Murmur worker channel closed.'));
    }

    /** The supervisor reaps entries when their owning channel resets or closes. */
    public function reap(): PromiseInterface
    {
        return resolve(false);
    }

    public function close(): PromiseInterface
    {
        return resolve(null);
    }
}
