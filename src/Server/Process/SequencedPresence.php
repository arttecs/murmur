<?php

namespace Arttecs\Murmur\Server\Process;

use Arttecs\Murmur\Server\Auth\Member;
use InvalidArgumentException;

/** @internal */
class SequencedPresence
{
    protected const ENTRY_LIMIT = 65536;

    protected array $entries = [];

    protected array $members = [];

    public function __construct(protected BatchLog $log, protected int $maxMembers, protected int $memberBytes) {}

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
            if (count($this->entries[$worker] ?? []) >= self::ENTRY_LIMIT) {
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

    public function leave(string $worker, string $topic, string $entry): void
    {
        $this->remove($worker, $topic."\0".$entry);
    }

    public function clear(string $worker): void
    {
        foreach (array_keys($this->entries[$worker] ?? []) as $key) {
            $this->remove($worker, $key);
        }
    }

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

    protected function append(string $topic, string $name, string $data): void
    {
        $this->log->append(['topics' => [$topic], 'name' => $name, 'data' => $data]);
    }
}
