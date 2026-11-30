<?php

use Arttecs\Murmur\Server\Auth\TokenIssuer;
use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\Log\MemoryEventLog;
use Arttecs\Murmur\Server\Log\RedisEventLog;
use Arttecs\Murmur\Server\Presence\RedisPresenceKeys;
use Arttecs\Murmur\Tests\Support\ServerHarness;
use Arttecs\Murmur\Tests\Support\SseReader;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;

use function React\Async\await;

trait PausesPresenceReplay
{
    public ?Deferred $replayGate = null;

    public function since(EventId $after, array $topics, int $limit, ?callable $filter = null): PromiseInterface
    {
        return $this->pauseReplay(fn () => parent::since($after, $topics, $limit, $filter));
    }

    /** Hold a snapshot until the test admits the other presence member. */
    private function pauseReplay(callable $snapshot): PromiseInterface
    {
        $gate = $this->replayGate;
        $this->replayGate = null;

        return $gate === null
            ? $snapshot()
            : $gate->promise()->then($snapshot);
    }
}

it('samples presence at or after replay delivery starts', function (string $driver, string $mode) {
    $client = null;
    if ($driver === 'redis') {
        [$client, $stream, $url] = redisStream();
        $log = new class($url, $stream) extends RedisEventLog
        {
            use PausesPresenceReplay;

            public function tailAfterAttach(bool $mixed = false): PromiseInterface
            {
                return $this->pauseReplay(fn () => parent::tailAfterAttach($mixed));
            }
        };
        $append = fn (string $topic, string $name): string => await($client->xadd($stream, '*', 'topic', $topic, 'name', $name, 'data', '{}'));
    } else {
        $log = new class extends MemoryEventLog
        {
            use PausesPresenceReplay;
        };
        $append = fn (string $topic, string $name): string => (string) $log->append(new Event($topic, $name))->id;
    }

    $h = ServerHarness::start(['presenceLeaveGraceSeconds' => 0, 'maxReplayEvents' => $mode === 'overflow' ? 1 : 100], log: $log);
    $issuer = new TokenIssuer('test-secret-with-at-least-32-bytes');
    try {
        $cursor = $append('news', 'seed');
        $log->replayGate = $gate = new Deferred;
        $a = $issuer->issue(['presence-room'], 60, ['id' => 'a']);
        $query = "/sse?topics=presence-room&token={$a}";
        if ($mode !== 'cursorless') {
            $query .= '&lastEventId='.$cursor;
        }
        if ($mode === 'fresh') {
            $query .= '&fresh=presence-room';
        }
        $reader = SseReader::open($h->url($query));
        $reader->start(replaying: true);

        $b = $issuer->issue(['presence-room'], 60, ['id' => 'b']);
        $other = SseReader::open($h->url("/sse?topics=presence-room&token={$b}"));
        $other->start();
        do {
            $otherFrame = $other->next();
        } while ($otherFrame['event'] !== 'murmur.presence.members');
        $bPosition = json_decode($otherFrame['data'], true)['position'];
        if ($mode === 'overflow') {
            $append('presence-room', 'application.event');
        }
        $gate->resolve(null);

        $events = [];
        do {
            $frame = $reader->next();
            $events[] = $frame;
        } while ($frame['event'] !== 'murmur.presence.members');

        $attached = array_values(array_filter($events, fn (array $event): bool => $event['event'] === 'murmur.attached'));
        expect($attached)->toHaveCount(1);
        $snapshot = json_decode($frame['data'], true);
        expect(array_column($snapshot['members'], 'id'))->toEqualCanonicalizing(['a', 'b']);
        expect(EventId::tryParse($snapshot['position'])->compare(EventId::tryParse($attached[0]['id'])))->toBeGreaterThanOrEqual(0);
        if ($mode === 'plain') {
            expect(array_column($events, 'id'))->toContain($bPosition);
        }
        expect(in_array('murmur.gap', array_column($events, 'event'), true))->toBe($mode === 'overflow');
    } finally {
        $h->stop();
        if ($client !== null) {
            $keys = await($client->keys(RedisPresenceKeys::namespace($stream).'*'));
            await($client->del($stream, ...$keys));
        }
    }
})->with(['memory', 'redis'])->with(['fresh', 'overflow', 'plain', 'cursorless']);
