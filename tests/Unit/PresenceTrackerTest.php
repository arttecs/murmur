<?php

use Arttecs\Murmur\Server\Auth\Member;
use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\Http\HeldConnection;
use Arttecs\Murmur\Server\Log\MemoryEventLog;
use Arttecs\Murmur\Server\Metrics;
use Arttecs\Murmur\Server\Presence\MemoryPresenceStore;
use Arttecs\Murmur\Server\Presence\PresenceSnapshot;
use Arttecs\Murmur\Server\Presence\PresenceStore;
use Arttecs\Murmur\Server\Presence\PresenceTracker;
use Arttecs\Murmur\Tests\Support\ManualPresenceLoop;
use React\EventLoop\Loop;
use React\EventLoop\Timer\Timer;
use React\EventLoop\TimerInterface;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;
use React\Stream\ThroughStream;

use function React\Async\await;
use function React\Promise\reject;
use function React\Promise\resolve;

beforeEach(function () {
    $this->store = new class(new MemoryEventLog, 10) extends MemoryPresenceStore
    {
        public array $joinResponses = [];

        public array $leaveResponses = [];

        public array $heartbeats = [];

        public int $leaves = 0;

        public function join(string $topic, string $entry, Member $member): PromiseInterface
        {
            return array_shift($this->joinResponses) ?? parent::join($topic, $entry, $member);
        }

        public function leave(string $topic, string $entry): PromiseInterface
        {
            $this->leaves++;

            return array_shift($this->leaveResponses) ?? parent::leave($topic, $entry);
        }

        public function heartbeat(): PromiseInterface
        {
            $answer = array_shift($this->heartbeats) ?? 'generation';

            return $answer instanceof Throwable ? reject($answer) : resolve($answer);
        }
    };
    $this->loop = new ManualPresenceLoop(Loop::get());
    $this->tracker = new PresenceTracker($this->store, $this->loop, 'node', 10, 2048, new Metrics);
    $stream = new ThroughStream;
    $this->frames = [];
    $stream->on('data', function (string $frame): void {
        $this->frames[] = $frame;
    });
    $this->connection = new HeldConnection($stream);
    $this->connection->release();
    $this->member = new Member('member');
});

afterEach(function () {
    $this->tracker->close();
    $this->connection->close();
});

function trackerFrames(array $frames, string $name): array
{
    return array_values(array_filter($frames, fn (string $frame): bool => str_starts_with($frame, 'event: murmur.presence.'.$name)));
}

it('cancels the grace timer on rejoin and forgets timers on shutdown without leaving', function () {
    $this->tracker->update($this->connection, ['presence-room'], ['presence-room' => $this->member]);
    $this->tracker->update($this->connection, [], []);
    expect($this->loop->pendingTimers())->toBe(1);
    $this->tracker->update($this->connection, ['presence-room'], ['presence-room' => $this->member]);
    expect($this->loop->pendingTimers())->toBe(0);
    $this->tracker->detach($this->connection, 'shutdown');
    expect($this->store->leaves)->toBe(0);

    $this->tracker->update($this->connection, ['presence-room'], ['presence-room' => $this->member]);
    $this->tracker->update($this->connection, [], []);
    $this->tracker->detach($this->connection, 'shutdown');
    expect($this->loop->pendingTimers())->toBe(0);
    expect($this->store->leaves)->toBe(0);
});

it('retries failing leaves and rejoins after an in-flight leave completes', function () {
    $rejected = new Deferred;
    $running = new Deferred;
    $this->store->leaveResponses = [$rejected->promise(), $running->promise()];
    $this->tracker->update($this->connection, ['presence-room'], ['presence-room' => $this->member]);
    $this->tracker->update($this->connection, [], []);
    $this->loop->fire();
    $rejected->reject(new RuntimeException('leave unavailable'));
    expect($this->loop->nextDelay())->toBe(0.25);
    $this->loop->fire();
    expect($this->store->leaves)->toBe(2);

    $this->tracker->update($this->connection, ['presence-room'], ['presence-room' => $this->member]);
    expect(trackerFrames($this->frames, 'members'))->toHaveCount(1);
    $running->resolve(null);
    expect(trackerFrames($this->frames, 'members'))->toHaveCount(2);
});

it('suppresses a superseded pending snapshot and deduplicates failures until recovery', function () {
    $first = new Deferred;
    $next = new Deferred;
    $this->store->joinResponses = [$first->promise(), $next->promise()];
    $this->tracker->update($this->connection, ['presence-room'], ['presence-room' => $this->member]);
    $this->tracker->refresh();
    $first->resolve(new PresenceSnapshot([$this->member], new EventId(10, 0)));
    expect(trackerFrames($this->frames, 'members'))->toBe([]);
    $next->resolve(new PresenceSnapshot([$this->member], new EventId(10, 1)));
    expect(trackerFrames($this->frames, 'members'))->toHaveCount(1);

    $this->store->joinResponses = [reject(new RuntimeException('unavailable')), reject(new RuntimeException('unavailable'))];
    $this->tracker->refresh();
    expect($this->loop->nextDelay())->toBe(0.25);
    $this->loop->fire();
    expect(trackerFrames($this->frames, 'failed'))->toHaveCount(1);
    expect($this->loop->nextDelay())->toBe(0.5);
    $this->loop->fire();

    $this->store->joinResponses = [reject(new RuntimeException('unavailable'))];
    $this->tracker->refresh();
    expect(trackerFrames($this->frames, 'failed'))->toHaveCount(2);
    expect($this->loop->nextDelay())->toBe(0.25);
});

it('refreshes only when a heartbeat observes a different generation after an error', function () {
    $this->store->heartbeats = ['a', new RuntimeException('timeout'), 'a', 'b', 'b'];
    await($this->tracker->check());
    $this->tracker->update($this->connection, ['presence-room'], ['presence-room' => $this->member]);
    expect(fn () => await($this->tracker->check()))->toThrow(RuntimeException::class);
    await($this->tracker->check());
    expect(trackerFrames($this->frames, 'members'))->toHaveCount(1);
    await($this->tracker->check());
    await($this->tracker->check());
    expect(trackerFrames($this->frames, 'members'))->toHaveCount(2);
});

it('awaits the initial lease before joining and keeps heartbeats independent of reap', function () {
    $loop = new class(Loop::get()) extends ManualPresenceLoop
    {
        public Closure $tick;

        public function addPeriodicTimer($interval, $callback): TimerInterface
        {
            $this->tick = $callback(...);

            return new Timer($interval, $callback, true);
        }

        public function cancelTimer(TimerInterface $timer): void
        {
            if (! $timer->isPeriodic()) {
                parent::cancelTimer($timer);
            }
        }
    };
    $lease = new Deferred;
    $reap = new Deferred;
    $continued = new Deferred;
    $joinCalls = 0;
    $heartbeatCalls = 0;
    $reapCalls = 0;
    $store = new class($lease, $reap, $continued, $joinCalls, $heartbeatCalls, $reapCalls) implements PresenceStore
    {
        public function __construct(
            private Deferred $lease,
            private Deferred $reap,
            private Deferred $continued,
            private int &$joins,
            private int &$heartbeats,
            private int &$reaps,
        ) {}

        public function join(string $topic, string $entry, Member $member): PromiseInterface
        {
            $this->joins++;

            return resolve(new PresenceSnapshot([$member], null));
        }

        public function leave(string $topic, string $entry): PromiseInterface
        {
            return resolve(null);
        }

        public function heartbeat(): PromiseInterface
        {
            return ++$this->heartbeats === 1 ? $this->lease->promise() : resolve('generation');
        }

        public function reap(): PromiseInterface
        {
            if (++$this->reaps === 1) {
                return $this->reap->promise();
            }
            $this->continued->resolve(null);

            return resolve(false);
        }

        public function close(): PromiseInterface
        {
            return resolve(null);
        }
    };
    $tracker = new PresenceTracker($store, $loop, 'node', 10, 2048, new Metrics);
    try {
        $tracker->update($this->connection, ['presence-room'], ['presence-room' => $this->member]);
        expect($heartbeatCalls)->toBe(1)->and($joinCalls)->toBe(0);
        $lease->resolve('generation');
        expect($joinCalls)->toBe(1);

        ($loop->tick)();
        ($loop->tick)();
        expect($heartbeatCalls)->toBe(3)->and($reapCalls)->toBe(1)->and($joinCalls)->toBe(1);
        $reap->resolve(true);
        await($continued->promise());
        expect($reapCalls)->toBe(2);
    } finally {
        $tracker->close();
    }
});
