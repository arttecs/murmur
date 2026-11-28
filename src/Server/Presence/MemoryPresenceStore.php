<?php

namespace Arttecs\Murmur\Server\Presence;

use Arttecs\Murmur\Server\Auth\Member;
use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\Log\MemoryEventLog;
use React\Promise\PromiseInterface;

use function React\Promise\resolve;

/**
 * In-process presence state for the HTTP driver.
 *
 * @internal
 */
class MemoryPresenceStore implements PresenceStore
{
    /** @var array<string, array<string, string>> */
    private array $entries = [];

    /** @var array<string, array<string, array{member: Member, count: int}>> */
    private array $members = [];

    public function __construct(private MemoryEventLog $log, private int $maxMembers, private int $maxMemberBytes = Member::DEFAULT_MAX_BYTES) {}

    public function join(string $topic, string $entry, Member $member): PromiseInterface
    {
        return resolve(null)->then(function () use ($topic, $entry, $member): PresenceSnapshot|PresenceFailure {
            if (! isset($this->entries[$topic][$entry])) {
                $claim = $member->claim($this->maxMemberBytes);
                $id = $member->id;
                $isNew = ! isset($this->members[$topic][$id]);

                if ($isNew && count($this->members[$topic] ?? []) >= $this->maxMembers) {
                    return PresenceFailure::Full;
                }

                $event = $isNew ? new Event($topic, 'murmur.presence.joined', $claim) : null;
                $this->entries[$topic][$entry] = $id;
                $this->members[$topic][$id] ??= ['member' => $member, 'count' => 0];
                $this->members[$topic][$id]['count']++;

                if ($event !== null) {
                    $this->log->append($event);
                }
            }

            return new PresenceSnapshot(array_column($this->members[$topic] ?? [], 'member'), $this->log->position());
        });
    }

    public function leave(string $topic, string $entry): PromiseInterface
    {
        return resolve(null)->then(function () use ($topic, $entry): void {
            $id = $this->entries[$topic][$entry] ?? null;
            if ($id === null) {
                return;
            }

            unset($this->entries[$topic][$entry]);
            if (--$this->members[$topic][$id]['count'] === 0) {
                unset($this->members[$topic][$id]);
                if ($this->members[$topic] === []) {
                    unset($this->entries[$topic], $this->members[$topic]);
                }

                $this->log->append(new Event($topic, 'murmur.presence.left', ['id' => $id]));
            }
        });
    }

    public function heartbeat(): PromiseInterface
    {
        return resolve('memory');
    }

    public function reap(): PromiseInterface
    {
        return resolve(false);
    }

    public function close(): PromiseInterface
    {
        return resolve(null);
    }
}
