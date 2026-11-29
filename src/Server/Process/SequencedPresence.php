<?php

namespace Arttecs\Murmur\Server\Process;

use Arttecs\Murmur\Server\Auth\Member;
use InvalidArgumentException;

/** @internal */
class SequencedPresence
{
    /** Entries grouped by worker incarnation. */
    protected array $entries = [];

    /** Distinct member data and reference counts grouped by topic. */
    protected array $members = [];

    /** Configure per-topic and per-worker membership limits. */
    public function __construct(protected BatchLog $log, protected int $maxMembers, protected int $memberBytes, protected int $maxEntries) {}

    /** Return a snapshot at the current sequenced position. */
    public function join(string $worker, string $topic, string $entry, Member $member): array
    {
        $key = $topic."\0".$entry;
        $id = $member->id;
        $existing = $this->entries[$worker][$key] ?? null;
        if ($existing !== null && $existing[1] !== $id) {
            throw new InvalidArgumentException('A Murmur presence entry cannot change member ID.');
        }

        if ($existing === null) {
            if (! isset($this->members[$topic][$id]) && count($this->members[$topic] ?? []) >= $this->maxMembers) {
                return ['status' => 'full'];
            }
            if (count($this->entries[$worker] ?? []) >= $this->maxEntries) {
                return ['status' => 'unavailable'];
            }
            if (! isset($this->members[$topic][$id])) {
                $json = json_encode($member->claim($this->memberBytes), JSON_THROW_ON_ERROR);
                $this->append($topic, 'murmur.presence.joined', $json);
                $this->members[$topic][$id] = ['json' => $json, 'count' => 0];
            }
            $this->entries[$worker][$key] = [$topic, $id];
            $this->members[$topic][$id]['count']++;
        }

        return [
            'status' => 'joined',
            'position' => $this->log->position(),
            'members' => array_column($this->members[$topic], 'json'),
        ];
    }

    /** Remove an entry from its owner. */
    public function leave(string $worker, string $topic, string $entry): void
    {
        $this->remove($worker, $topic."\0".$entry);
    }

    /** Remove all entries held by a departed worker. */
    public function clear(string $worker): void
    {
        foreach (array_keys($this->entries[$worker] ?? []) as $key) {
            $this->remove($worker, $key);
        }
    }

    /** Append a leave when the final reference to a member is released. */
    protected function remove(string $worker, string $key): void
    {
        $entry = $this->entries[$worker][$key] ?? null;
        if ($entry === null) {
            return;
        }

        [$topic, $id] = $entry;
        unset($this->entries[$worker][$key]);
        if ($this->entries[$worker] === []) {
            unset($this->entries[$worker]);
        }
        if (--$this->members[$topic][$id]['count'] === 0) {
            unset($this->members[$topic][$id]);
            if ($this->members[$topic] === []) {
                unset($this->members[$topic]);
            }
            $this->append($topic, 'murmur.presence.left', json_encode(['id' => $id], JSON_THROW_ON_ERROR));
        }
    }

    /** Append a membership event without sender exclusion. */
    protected function append(string $topic, string $name, string $data): void
    {
        $this->log->append(['topics' => [$topic], 'name' => $name, 'data' => $data]);
    }
}
