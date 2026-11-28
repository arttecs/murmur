<?php

use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\Log\RedisEventLog;

it('accepts only bounded presence transitions on presence topics from Redis', function (string $topic, string $name, string $data, bool $accepted) {
    $log = new class('redis://localhost', 'events', maxPayloadBytes: 64) extends RedisEventLog
    {
        public function decode(array $entry): ?Event
        {
            return parent::decode($entry);
        }
    };
    try {
        expect($log->decode(['1-0', ['topic', $topic, 'name', $name, 'data', $data]]) !== null)->toBe($accepted);
    } finally {
        $log->close();
    }
})->with([
    ['presence-room', 'murmur.presence.joined', '{"id":"member"}', true],
    ['presence-room', 'murmur.presence.left', '{"id":"member"}', true],
    ['news', 'murmur.presence.joined', '{"id":"member"}', false],
    ['presence-room', 'murmur.presence.members', '{}', false],
    ['presence-room', 'murmur.presence.failed', '{}', false],
    ['presence-room', 'murmur.presence.joined', '{"id":"'.str_repeat('x', 70).'"}', false],
]);
