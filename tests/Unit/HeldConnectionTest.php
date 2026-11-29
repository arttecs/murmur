<?php

use Arttecs\Murmur\Server\Auth\Member;
use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\Http\HeldConnection;
use Arttecs\Murmur\Server\Log\MemoryEventLog;
use Arttecs\Murmur\Server\Metrics;
use Arttecs\Murmur\Server\Presence\MemoryPresenceStore;
use Arttecs\Murmur\Server\Presence\PresenceTracker;
use Arttecs\Murmur\Server\Replay;
use Arttecs\Murmur\Server\Sse\Frame;
use Arttecs\Murmur\Tests\Support\ManualPresenceLoop;
use React\EventLoop\Loop;
use React\Promise\PromiseInterface;
use React\Stream\ThroughStream;

beforeEach(function () {
    $this->stream = new ThroughStream;
    $this->frames = [];
    $this->stream->on('data', function (string $frame): void {
        $this->frames[] = $frame;
    });
});

it('writes replay before held events and sends subsequent events immediately', function () {
    $connection = new HeldConnection($this->stream, cursor: new EventId(10, 0));
    $replayed = new Event('news', 'replay', id: new EventId(10, 2));
    $queued = new Event('news', 'queued', id: new EventId(10, 3));
    $live = new Event('news', 'live', id: new EventId(10, 4));
    $heartbeat = Frame::comment();

    $connection->sendEvent(new Event('news', 'older', id: new EventId(10, 1)));
    $connection->sendEvent(new Event('news', 'duplicate', id: new EventId(10, 2)));
    $connection->sendEvent($queued);
    $connection->send($heartbeat);
    expect($this->frames)->toBe([]);

    $retry = Frame::retry(3000);
    $gap = Frame::gap();
    $connection->sendImmediately($retry);
    $connection->sendImmediately($gap);
    expect($this->frames)->toBe([$retry, $gap]);

    $connection->release(new Replay(false, [$replayed], $replayed->id));
    expect($this->frames)->toBe([$retry, $gap, Frame::event($replayed), Frame::attached($replayed->id), Frame::event($queued), $heartbeat]);

    $connection->sendEvent($live);
    expect($this->frames)->toBe([$retry, $gap, Frame::event($replayed), Frame::attached($replayed->id), Frame::event($queued), $heartbeat, Frame::event($live)]);
});

it('drops held events when the connection closes before release', function () {
    $connection = new HeldConnection($this->stream);
    $connection->sendEvent(new Event('news', 'held'));

    $connection->close();
    $connection->release(new Replay(false, [new Event('news', 'replay')], null));

    expect($connection->isClosed())->toBeTrue();
    expect($this->frames)->toBe([]);
});

it('evicts a held connection when its encoded event bytes exceed the limit', function () {
    $first = new Event('news', 'first', ['message' => 'hello'], new EventId(10, 1));
    $second = new Event('news', 'second', id: new EventId(10, 2));
    $connection = new HeldConnection($this->stream, maxBufferBytes: strlen(Frame::event($first).Frame::event($second)));

    $connection->sendEvent($first);
    $connection->sendEvent($second);
    expect($connection->isClosed())->toBeFalse();

    $connection->sendEvent(new Event('news', 'overflow'));
    expect($connection->isClosed())->toBeTrue();
    expect($this->stream->isWritable())->toBeFalse();
});

it('drops events at or behind the last written id after going live', function () {
    $connection = new HeldConnection($this->stream, cursor: new EventId(10, 0));
    $replayed = new Event('news', 'replay', id: new EventId(10, 2));
    $held = new Event('news', 'held', id: new EventId(10, 3));
    $live = new Event('news', 'live', id: new EventId(10, 4));
    $connection->sendEvent($held);
    $connection->sendEvent($replayed);
    $connection->release(new Replay(false, [$replayed], $replayed->id));

    $connection->sendEvent($replayed);
    $connection->sendEvent($held);
    $connection->sendEvent($live);
    $connection->sendEvent($live);
    $connection->sendEvent($held);

    expect($this->frames)->toBe([Frame::event($replayed), Frame::attached($replayed->id), Frame::event($held), Frame::event($live)]);
});

it('keeps the marker and watermark at the last written id when replay exceeds the sampled tail', function () {
    $connection = new HeldConnection($this->stream, cursor: new EventId(10, 1));
    $event = new Event('news', 'ahead-of-tail', id: new EventId(10, 3));

    $connection->release(new Replay(false, [$event], new EventId(10, 2)));
    $connection->sendEvent($event);

    expect($this->frames)->toBe([
        Frame::event($event),
        "id: 10-3\nevent: murmur.attached\ndata: {}\n\n",
    ]);
});

it('always writes events without an id without resetting its last written id', function () {
    $cursor = new EventId(10, 2);
    $connection = new HeldConnection($this->stream, cursor: $cursor);
    $alreadySeen = new Event('news', 'old', id: $cursor);
    $unidentified = new Event('news', 'unidentified');
    $connection->sendEvent($alreadySeen);
    $connection->sendEvent($unidentified);
    $connection->release(new Replay(false, [$alreadySeen, $unidentified], $cursor));

    $connection->sendEvent($unidentified);
    $connection->sendEvent($alreadySeen);

    expect($this->frames)->toBe([Frame::event($unidentified), Frame::attached($cursor), Frame::event($unidentified), Frame::event($unidentified)]);
});

it('delivers the next memory event even when the cursor is ahead of the log', function (bool $empty) {
    $log = new MemoryEventLog;
    $tail = $empty ? null : $log->append(new Event('news', 'old'))->id;
    $cursor = new EventId(999999999999999999, 0);
    $connection = new HeldConnection($this->stream, cursor: $cursor);
    $log->subscribe($connection->sendEvent(...));

    $replay = React\Async\await($log->since($cursor, ['news'], 1000));
    expect($replay->tail)->toBe($tail);
    $connection->release($replay);
    $live = $log->append(new Event('news', 'live'));

    expect($this->frames)->toBe([Frame::attached($tail), Frame::event($live)]);
})->with(['empty log' => [true], 'nonempty log' => [false]]);

it('reports a gap once when a gap frame arrives while a replay that has a gap is pending', function () {
    $stream = new ThroughStream;
    $output = '';
    $stream->on('data', function (string $data) use (&$output): void {
        $output .= $data;
    });
    $connection = new HeldConnection($stream, 1048576);
    $connection->send(Frame::gap());
    $connection->release(new Replay(true, [], null));

    expect(substr_count($output, 'event: murmur.gap'))->toBe(1);
});

it('keeps a gap frame that arrives while a replay without a gap is pending', function () {
    $stream = new ThroughStream;
    $output = '';
    $stream->on('data', function (string $data) use (&$output): void {
        $output .= $data;
    });
    $connection = new HeldConnection($stream, 1048576);
    $connection->send(Frame::gap());
    $connection->release(new Replay(false, [], null));

    expect(substr_count($output, 'event: murmur.gap'))->toBe(1);
});

it('steps over undispatched history and releases newer held events exactly once', function () {
    $cursor = new EventId(10, 1);
    $connection = new HeldConnection($this->stream, cursor: $cursor);
    $replayed = new Event('news', 'replayed', id: new EventId(10, 2));
    $old = new Event('news', 'lagging', id: new EventId(10, 3));
    $live = new Event('news', 'held', id: new EventId(10, 5));
    $connection->sendEvent($old);
    $connection->sendEvent($live);

    $connection->release(new Replay(true, [$replayed], new EventId(10, 4)));
    $connection->sendEvent($old);
    $connection->sendEvent($live);
    $connection->release();

    expect($this->frames)->toBe([
        "event: murmur.gap\ndata: {}\n\n",
        Frame::event($replayed),
        "id: 10-4\nevent: murmur.attached\ndata: {}\n\n",
        Frame::event($live),
    ]);
});

it('caps the transition count for a snapshot blocked on drain', function (int $transitions) {
    $log = new MemoryEventLog;
    $loop = Loop::get();
    $connection = new class($this->stream, 65536) extends HeldConnection
    {
        public bool $blocked = false;

        public function sendImmediately(string $frame): void
        {
            parent::sendImmediately($frame);
            if (! $this->blocked && str_contains($frame, '"more":true')) {
                $this->blocked = true;
                $this->bufferedBytes = 32768;
            }
        }
    };
    $metrics = new Metrics;
    $store = new class($log, 100) extends MemoryPresenceStore
    {
        public ?WeakReference $decoded = null;

        public function join(string $topic, string $entry, Member $member): PromiseInterface
        {
            return parent::join($topic, $entry, $member)->then(function ($result) {
                $this->decoded = WeakReference::create($result);

                return $result;
            });
        }
    };
    $tracker = new PresenceTracker($store, $loop, 'node', 0, 2048, $metrics);
    for ($i = 0; $i < 8; $i++) {
        $store->join('presence-room', 'other.'.$i, new Member((string) $i, str_repeat('x', 1500)));
    }
    $store->join('presence-room', 'node.'.$connection->handle, new Member('observer'));
    $log->subscribe($connection->sendEvent(...));
    $connection->release();
    $tracker->update($connection, ['presence-room'], ['presence-room' => new Member('observer')]);
    $snapshots = fn () => array_values(array_map(
        fn (string $frame) => json_decode(explode("\ndata: ", $frame, 2)[1], true),
        array_filter($this->frames, fn (string $frame) => str_starts_with($frame, 'event: murmur.presence.members')),
    ));
    expect($snapshots())->toHaveCount(1);
    expect($connection->queuedPresenceBytes())->toBeGreaterThan(0);
    $decodedReleased = $store->decoded !== null && $store->decoded->get() === null;
    $first = $snapshots()[0];

    for ($i = 0; $i < $transitions; $i++) {
        $log->append(new Event('presence-room', 'murmur.presence.joined', ['id' => 'live']));
    }
    $this->stream->emit('drain');

    if ($transitions > 512) {
        expect($snapshots())->toBe([$first]);
        $tracker->refresh();
        expect($snapshots())->toBe([$first]);
        \React\Async\delay(0.3);
        expect($snapshots()[1]['part'])->toBe(0);
        expect($snapshots()[1]['position'])->not->toBe($first['position']);
        expect($metrics->value('murmur_presence_failures_total', ['reason' => 'churn']))->toBe(1);
    } else {
        expect($snapshots()[1]['position'])->toBe($first['position']);
    }
    $last = array_slice($snapshots(), -1)[0];
    expect($last)->not->toHaveKey('more');
    $tracker->close();
    expect($decodedReleased)->toBeTrue();
})->with([512, 513]);

it('streams several large snapshots through the chunk budget without disconnecting', function () {
    $log = new MemoryEventLog;
    $store = new MemoryPresenceStore($log, 100);
    $tracker = new PresenceTracker($store, Loop::get(), 'node', 0, 2048, new Metrics);
    $connection = new class($this->stream, 65536) extends HeldConnection
    {
        public function sendImmediately(string $frame): void
        {
            parent::sendImmediately($frame);
            if (str_starts_with($frame, 'event: murmur.presence.members')) {
                $this->bufferedBytes += strlen($frame);
            }
        }
    };
    $topics = [];
    $members = [];
    for ($i = 0; $i < 6; $i++) {
        $topic = 'presence-room-'.$i;
        $topics[] = $topic;
        $members[$topic] = new Member('owner');
        for ($j = 0; $j < 99; $j++) {
            $store->join($topic, 'other.'.$j, new Member((string) $j, str_repeat('x', 1950)));
        }
    }
    $tracker->update($connection, $topics, $members);
    expect($this->frames)->toBe([]);
    $connection->release();
    expect(count($this->frames))->toBeLessThan(15);
    for ($i = 0; $i < 60; $i++) {
        $this->stream->emit('drain');
    }

    $assembled = [];
    $finished = [];
    foreach (array_slice($this->frames, 1) as $frame) {
        expect(strlen($frame))->toBeLessThanOrEqual(8192);
        $snapshot = json_decode(explode("\ndata: ", $frame, 2)[1], true);
        $topic = $snapshot['topic'];
        expect($snapshot['part'])->toBe(count($assembled[$topic] ?? []));
        $assembled[$topic][] = $snapshot['members'];
        if (! isset($snapshot['more'])) {
            $finished[] = $topic;
        }
    }
    expect($finished)->toBe($topics);
    foreach ($assembled as $chunks) {
        expect(array_merge(...$chunks))->toHaveCount(100);
    }
    expect($connection->isClosed())->toBeFalse();
    $tracker->close();
});

it('writes a gap queued during replay before its replacement snapshot', function () {
    $connection = new HeldConnection($this->stream);
    $connection->send(Frame::gap());
    $connection->queuePresence('presence-room', function () use ($connection): bool {
        $connection->sendImmediately("event: murmur.presence.members\ndata: {}\n\n");

        return true;
    });
    $connection->release();
    expect($this->frames)->toBe([Frame::attached(null), Frame::gap(), "event: murmur.presence.members\ndata: {}\n\n"]);
});

it('closes a snapshot queue that stops making progress and renews the deadline on chunk writes', function (bool $progress) {
    $loop = new ManualPresenceLoop(Loop::get());
    $connection = new class($this->stream, 65536, loop: $loop) extends HeldConnection
    {
        public function sendImmediately(string $frame): void
        {
            parent::sendImmediately($frame);
            if (str_starts_with($frame, 'chunk')) {
                $this->bufferedBytes = 32768;
            }
        }
    };
    $connection->release();
    $chunks = ['chunk1', 'chunk2', 'chunk3'];
    $remaining = $chunks;
    $connection->queuePresence('presence-room', function () use ($connection, &$remaining): bool {
        $connection->writePresenceChunk('presence-room', array_shift($remaining));

        return $remaining === [];
    }, 18);
    expect($connection->queuedPresenceBytes())->toBe(12);
    expect($loop->nextDelay())->toBe(60.0);
    if ($progress) {
        $timer = new ReflectionProperty(HeldConnection::class, 'presenceDeadline');
        $originalDeadline = $timer->getValue($connection);
        $this->stream->emit('drain');
        expect($connection->queuedPresenceBytes())->toBe(6);
        expect($timer->getValue($connection))->not->toBe($originalDeadline);
        expect($loop->pendingTimers())->toBe(1);
        expect($loop->nextDelay())->toBe(60.0);
        $this->stream->emit('drain');
        expect($connection->queuedPresenceBytes())->toBe(0);
        expect($loop->pendingTimers())->toBe(0);
        expect($connection->isClosed())->toBeFalse();
    } else {
        $reason = null;
        $connection->onClose(function (string $closed) use (&$reason): void {
            $reason = $closed;
        });
        $loop->fire();
        expect($reason)->toBe('slow_consumer');
        expect($connection->queuedPresenceBytes())->toBe(0);
    }
})->with([false, true]);
