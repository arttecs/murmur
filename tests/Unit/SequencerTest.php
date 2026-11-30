<?php

use Arttecs\Murmur\Server\Log\ReplicaEventLog;
use Arttecs\Murmur\Server\Process\BatchLog;
use Arttecs\Murmur\Server\Process\Channel;
use Arttecs\Murmur\Server\Process\PendingRequests;
use Arttecs\Murmur\Server\Process\Sequencer;
use Arttecs\Murmur\Server\Process\WorkerBus;
use Arttecs\Murmur\Server\Process\WorkerOutput;
use Arttecs\Murmur\Server\Process\WorkerProtocol;
use Arttecs\Murmur\Server\Relay\ChannelSubscriptionRelay;
use Arttecs\Murmur\Server\Relay\ChannelWhisperFanout;
use Arttecs\Murmur\Server\Server;
use Arttecs\Murmur\Server\ServerConfig;
use Evenement\EventEmitter;
use React\EventLoop\StreamSelectLoop;
use React\Stream\ThroughStream;
use React\Stream\WritableStreamInterface;

use function React\Async\await;

/** A worker pipe that accepts one frame and waits for an explicit drain. */
class SequencerTestPipe extends EventEmitter implements WritableStreamInterface
{
    /** Captured frames in delivery order. */
    public array $frames = [];

    /** Report that the test pipe remains open. */
    public function isWritable(): bool
    {
        return true;
    }

    /** End the test pipe. */
    public function end($data = null): void
    {
        $this->close();
    }

    /** Notify listeners that the test pipe closed. */
    public function close(): void
    {
        $this->emit('close');
    }

    /** Accept a frame into the pipe and apply backpressure. */
    public function write($data): bool
    {
        $this->frames[] = json_decode(explode("\n", $data, 2)[0], true);

        return false;
    }

    /** Drain all queued frames. */
    public function flush(): void
    {
        for ($count = 0; $count < 4096; $count++) {
            $previous = count($this->frames);
            $this->emit('drain');
            if (count($this->frames) === $previous) {
                return;
            }
        }

        throw new RuntimeException('The sequencer did not finish sending frames.');
    }
}

/** Attach a worker with a controllable outbound pipe. */
function sequencerTestWorker(Sequencer $sequencer, ?Closure $kill = null, int $frameLimit = 65_537): array
{
    $input = new ThroughStream;
    $pipe = new SequencerTestPipe;
    $channel = new Channel($input, $pipe, $frameLimit);
    $worker = $sequencer->attach($channel, $kill ?? fn () => throw new LogicException('Unexpected kill'));
    $channel->receive(fn (array $message) => $sequencer->receive($worker, $message));
    $pipe->flush();
    $sequencer->receive($worker, ['type' => 'ready']);

    return [$worker, $pipe, $input];
}

/** Build a valid single-topic publish with an explicit deadline. */
function sequencerTestPublish(int $request, ?int $deadline = null): array
{
    return [
        'type' => 'publish', 'request' => sprintf('%032x', $request),
        'deadline' => $deadline ?? hrtime(true) + 4_000_000_000,
        'topics' => ['news'], 'name' => 'update', 'data' => 'null',
    ];
}

it('acknowledges trimmed publishes after the reset while barriers wait for the retained batch', function () {
    $log = new BatchLog(1);
    $sequencer = new Sequencer($log, 2, 8192);
    [$origin, $pipe] = sequencerTestWorker($sequencer);
    [$other] = sequencerTestWorker($sequencer);
    $sequencer->receive($other, sequencerTestPublish(1));
    $sequencer->receive($origin, sequencerTestPublish(2));
    $sequencer->receive($origin, ['type' => 'barrier', 'request' => str_repeat('b', 32)]);
    $sequencer->receive($other, sequencerTestPublish(3));
    $pipe->flush();

    expect(array_column($pipe->frames, 'type'))->toBe(['reset', 'caught_up', 'batch', 'reset', 'published', 'batch', 'barrier_done'])
        ->and($pipe->frames[4]['ids'])->toBe([$pipe->frames[3]['floor']]);
});

it('rejects expired and over-budget publishes without appending and reserves a separate barrier', function () {
    $log = new BatchLog(2048);
    $sequencer = new Sequencer($log, 2, 8192);
    [$origin, $pipe] = sequencerTestWorker($sequencer);
    $sequencer->receive($origin, ['type' => 'barrier', 'request' => str_repeat('a', 32)]);
    $sequencer->receive($origin, ['type' => 'barrier', 'request' => str_repeat('b', 32)]);
    for ($request = 1; $request <= 1025; $request++) {
        $sequencer->receive($origin, sequencerTestPublish($request));
    }
    $sequencer->receive($origin, sequencerTestPublish(1026, hrtime(true) - 1));
    expect($log->head())->toBe(1024);

    for ($index = 0; $index < 3; $index++) {
        $pipe->emit('drain');
    }
    expect(array_column(array_slice($pipe->frames, 3, 3), 'type'))->toBe(['rejected', 'rejected', 'barrier_done']);
});

it('routes relay bursts in both directions while also streaming the log', function (int $count) {
    $sequencer = new Sequencer(new BatchLog(100), 2, 65_537);
    [$origin, $originPipe] = sequencerTestWorker($sequencer);
    [$target, $targetPipe] = sequencerTestWorker($sequencer);
    $node = str_repeat('b', 16);
    $sequencer->receive($target, ['type' => 'register', 'node' => $node]);
    $sequencer->receive($origin, sequencerTestPublish(1));
    $sequencer->receive($origin, sequencerTestPublish(2));

    foreach (range(1, $count) as $index) {
        $sequencer->receive($origin, [
            'type' => 'relay_send', 'request' => sprintf('%032x', $index),
            'node' => $node, 'body' => ['rev' => $index], 'deadline' => hrtime(true) + 10_000_000_000,
        ]);
    }
    $targetPipe->flush();
    $calls = array_filter($targetPipe->frames, fn (array $frame) => $frame['type'] === 'relay_call');
    expect($calls)->toHaveCount($count)
        ->and(array_column(array_slice($targetPipe->frames, 2, 4), 'type'))->toBe(['batch', 'relay_call', 'batch', 'relay_call']);
    foreach ($calls as $call) {
        $sequencer->receive($target, ['type' => 'relay_reply'] + $call);
    }
    $originPipe->flush();
    $results = array_filter($originPipe->frames, fn (array $frame) => $frame['type'] === 'relay_result');
    expect(array_column($results, 'body'))->toBe(array_column($calls, 'body'))
        ->and(array_column($results, 'busy'))->toBe([]);
})->with([1000, 2000]);

it('reports busy when a forwarded whisper exceeds the owner relay queue byte budget', function () {
    $sequencer = new Sequencer(new BatchLog(4), 2, 65_537);
    [$origin, $originPipe, $input] = sequencerTestWorker($sequencer);
    [$target, $targetPipe] = sequencerTestWorker($sequencer);
    $node = str_repeat('b', 16);
    $sequencer->receive($target, ['type' => 'register', 'node' => $node]);
    $sequencer->receive($origin, sequencerTestPublish(1));
    $input->write('{"type":"relay_send","request":"'.str_repeat('a', 32).'","node":"'.$node.'","deadline":'.(hrtime(true) + 4_000_000_000).',"body":{"value":1e400}}'."\n");
    foreach (range(1, 33) as $index) {
        $sequencer->receive($origin, [
            'type' => 'relay_send', 'request' => sprintf('%032x', $index),
            'node' => $node, 'body' => ['type' => 'whisper', 'data' => str_repeat('x', 65_000)], 'deadline' => hrtime(true) + 4_000_000_000,
        ]);
    }
    $originPipe->flush();
    $targetPipe->flush();

    expect(array_column($originPipe->frames, 'busy'))->toBe([true, true])
        ->and(array_count_values(array_column($targetPipe->frames, 'type'))['relay_call'])->toBe(32);
});

it('spares an idle worker and gives a blocked worker time to drain after a late monitor tick', function () {
    $sequencer = new Sequencer(new BatchLog(4), 2, 8192, 1.0);
    $killed = 0;
    $kill = function () use (&$killed): void {
        $killed++;
    };
    [$idle, $idlePipe] = sequencerTestWorker($sequencer, $kill);
    [$blocked] = sequencerTestWorker($sequencer, $kill);
    $sequencer->receive($blocked, sequencerTestPublish(1));
    $idlePipe->flush();

    $lastCheck = new ReflectionProperty($sequencer, 'lastCheck');
    $output = (new ReflectionProperty($sequencer, 'outputs'))->getValue($sequencer)[$blocked];
    $started = new ReflectionProperty($output, 'stallStartedAt');
    $blockedAt = new ReflectionProperty($output, 'blockedAt');
    $now = hrtime(true);
    $lastCheck->setValue($sequencer, $now - 1_000_000_000);
    $started->setValue($output, $now - 1_500_000_000);
    $blockedAt->setValue($output, $now - 1_500_000_000);
    $sequencer->checkProgress();
    expect($killed)->toBe(0);
    $sequencer->checkProgress();
    expect($killed)->toBe(0);

    $lastCheck->setValue($sequencer, hrtime(true) - 5_000_000_000);
    $started->setValue($output, hrtime(true) - 5_050_000_000);
    $blockedAt->setValue($output, hrtime(true) - 5_050_000_000);
    $sequencer->checkProgress();
    expect($killed)->toBe(0);

    $lastCheck->setValue($sequencer, hrtime(true) - 250_000_000);
    $started->setValue($output, hrtime(true) - 2_400_000_000);
    $sequencer->checkProgress();
    expect($killed)->toBe(1);
});

it('does not count calls held at capacity toward the capacity of later calls', function () {
    $pipe = new SequencerTestPipe;
    $channel = new Channel(new ThroughStream, $pipe);
    $loop = new StreamSelectLoop;
    $pending = new PendingRequests($loop, $channel);
    $accept = fn (array $message): bool => true;
    $requests = [];
    foreach (range(1, 4) as $call) {
        $pending->send(['type' => 'relay_send'], 5, $accept, maxPending: 2, waitForDrain: true);
    }
    $pipe->flush();
    $requests = array_column($pipe->frames, 'request');
    expect($requests)->toHaveCount(2);

    foreach ($requests as $request) {
        $pending->receive(['request' => $request], []);
    }
    $pending->send(['type' => 'relay_send'], 5, $accept, maxPending: 2, waitForDrain: true);
    $pipe->flush();
    expect($pipe->frames)->toHaveCount(3);
    $pending->close();
});

it('queues locally backpressured relay calls and leaves a busy result pending until its deadline', function () {
    $input = new ThroughStream;
    $pipe = new SequencerTestPipe;
    $channel = new Channel($input, $pipe);
    $channel->limitBacklog(128);
    $loop = new StreamSelectLoop;
    $relay = new ChannelSubscriptionRelay($channel, $loop);
    $node = str_repeat('b', 16);
    $results = [];
    $record = function ($value) use (&$results): void {
        $results[] = $value;
    };

    $relay->send($node, ['rev' => 1], 0.25)->then($record);
    $relay->send($node, ['rev' => 2], 0.25)->then($record);
    expect($pipe->frames)->toHaveCount(1)->and($results)->toBe([]);
    $pipe->emit('drain');
    expect($pipe->frames)->toHaveCount(2)->and($results)->toBe([]);

    $relay->receive([
        'type' => 'relay_result', 'request' => $pipe->frames[0]['request'],
        'node' => $node, 'body' => null, 'busy' => true,
    ]);
    expect($results)->toBe([]);
    $relay->receive([
        'type' => 'relay_result', 'request' => $pipe->frames[1]['request'],
        'node' => $node, 'body' => ['rev' => 2],
    ]);
    expect($results)->toBe([['rev' => 2]]);
    $loop->run();
    expect($results)->toBe([['rev' => 2], null]);
});

it('orders a live publish received while a replacement is still catching up', function () {
    $sequencer = new Sequencer(new BatchLog(4), 2, 8192);
    [$origin, $originPipe] = sequencerTestWorker($sequencer);
    $sequencer->receive($origin, sequencerTestPublish(1));
    $sequencer->receive($origin, sequencerTestPublish(2));
    $originPipe->flush();

    $replacement = new SequencerTestPipe;
    $sequencer->attach(new Channel(new ThroughStream, $replacement), fn () => throw new LogicException('Unexpected kill'));
    $replacement->emit('drain');
    expect(array_column($replacement->frames, 'type'))->toBe(['reset', 'batch']);

    $sequencer->receive($origin, sequencerTestPublish(3));
    $originPipe->flush();
    $replacement->flush();
    expect(array_column($replacement->frames, 'type'))->toBe(['reset', 'batch', 'batch', 'batch', 'caught_up'])
        ->and(array_column($replacement->frames, 'ids'))->toBe(array_column(array_filter(
            $originPipe->frames, fn (array $frame): bool => $frame['type'] === 'batch',
        ), 'ids'));
});

it('settles relay calls at and beyond capacity on close and drains unregistration', function () {
    $pipe = new SequencerTestPipe;
    $channel = new Channel(new ThroughStream, $pipe);
    $channel->limitBacklog(64);
    $loop = new StreamSelectLoop;
    $relay = new ChannelSubscriptionRelay($channel, $loop);
    $node = str_repeat('b', 16);
    $relay->listen($node, fn () => []);
    $settled = 0;
    foreach (range(1, 1001) as $rev) {
        $relay->send($node, ['rev' => $rev], 5)->then(function ($value) use (&$settled): void {
            expect($value)->toBeNull();
            $settled++;
        });
    }
    $relay->close();
    expect($settled)->toBe(1001)
        ->and(array_column($pipe->frames, 'type'))->toBe(['register']);
    $pipe->flush();
    expect(array_column($pipe->frames, 'type'))->toBe(['register', 'unregister']);
    $loop->addTimer(0.25, fn () => test()->fail('Relay timers survived close.'));
    $loop->futureTick(function () use ($loop): void {
        $timers = (new ReflectionProperty($loop, 'timers'))->getValue($loop);
        expect(count((new ReflectionProperty($timers, 'timers'))->getValue($timers)))->toBe(1);
        $loop->stop();
    });
    $loop->run();
});

it('bounds relay frames waiting for outbound pipe space and expires overflow at its deadline', function () {
    $pipe = new SequencerTestPipe;
    $channel = new Channel(new ThroughStream, $pipe);
    $channel->limitBacklog(64);
    $loop = new StreamSelectLoop;
    $relay = new ChannelSubscriptionRelay($channel, $loop);
    $node = str_repeat('b', 16);
    $relay->listen($node, fn () => []);
    $payload = str_repeat('x', 65_000);
    foreach (range(1, 32) as $rev) {
        $relay->send($node, ['rev' => $rev, 'data' => $payload], 5);
    }
    $expired = false;
    $relay->send($node, ['rev' => 33, 'data' => $payload], 0.1)->then(function ($value) use (&$expired): void {
        expect($value)->toBeNull();
        $expired = true;
    });
    $pipe->flush();
    expect(array_column(array_column($pipe->frames, 'body'), 'rev'))->toBe(range(1, 32))
        ->and($expired)->toBeFalse();
    $loop->addTimer(0.3, $loop->stop(...));
    $loop->run();
    expect($expired)->toBeTrue();
    $relay->close();
});

it('validates and preserves tab exclusions in replicated batches', function () {
    $base = str_repeat('a', 32);
    $tab = '0123456789abcdef';
    $batch = ['topics' => ['news'], 'ids' => ['1-0'], 'name' => 'updated', 'data' => 'null'];
    foreach ([$base, $base.'.'.$tab] as $except) {
        $message = $batch + ['except' => $except];
        expect(WorkerProtocol::validBatch($message, 1))->toBeTrue();
        $events = WorkerProtocol::events($message);
        expect($events[0]->except)->toBe($except)
            ->and($events[0]->excludes($base))->toBe($except === $base);
    }
    expect(WorkerProtocol::validBatch($batch + ['except' => $base.'.BAD'], 1))->toBeFalse();
});

it('validates and sequences worker membership mutations by owned entry', function () {
    $log = new BatchLog(30);
    $sequencer = new Sequencer($log, 2, 8192, maxMembers: 1, memberBytes: 64);
    [$a, $aPipe] = sequencerTestWorker($sequencer);
    [$b, $bPipe] = sequencerTestWorker($sequencer);
    $operation = [
        'type' => 'presence_join', 'request' => str_repeat('a', 32), 'topic' => 'presence-room',
        'entry' => str_repeat('a', 16).'.'.str_repeat('b', 32), 'deadline' => hrtime(true) + 5_000_000_000,
        'data' => '{"id":"ada"}',
    ];
    foreach ([
        ['topic' => 'news'], ['request' => []], ['topic' => 'presence-room bad'], ['entry' => '.'],
        ['data' => 'not JSON'], ['data' => '{"id":"'.str_repeat('x', 64).'"}'], ['deadline' => 0],
    ] as $invalid) {
        $sequencer->receive($a, $invalid + $operation);
    }
    $sequencer->receive($a, ['name' => 'murmur.presence.joined'] + sequencerTestPublish(1));
    expect($log->head())->toBe(0);

    $sequencer->receive($a, $operation);
    $sequencer->receive($a, $operation);
    $sequencer->receive($b, ['data' => '{"id":"ben"}'] + $operation);
    $sequencer->receive($b, $operation);
    $bPipe->flush();
    expect($log->head())->toBe(1)
        ->and(array_column($bPipe->frames, 'status'))->toBe(['full', 'joined'])
        ->and($bPipe->frames[2]['name'])->toBe('murmur.presence.joined')
        ->and($bPipe->frames[4]['position'])->toBe($bPipe->frames[2]['ids'][0]);

    $leave = ['type' => 'presence_leave'] + $operation;
    $sequencer->receive($a, ['entry' => str_repeat('b', 16).'.'.str_repeat('c', 32)] + $leave);
    $sequencer->receive($a, $leave);
    $sequencer->receive($a, $leave);
    expect($log->head())->toBe(1);

    $sequencer->detach($b);
    $sequencer->detach($b);
    $sequencer->checkProgress();
    $aPipe->flush();
    expect($log->head())->toBe(2)
        ->and(array_column($aPipe->frames, 'name'))->toBe(['murmur.presence.joined', 'murmur.presence.left']);
});

it('keeps a worker presence entry when its replica falls off retained history', function () {
    $log = new BatchLog(1);
    $sequencer = new Sequencer($log, 2, 8192, maxMembers: 2);
    [$a, $pipe] = sequencerTestWorker($sequencer);
    [$b] = sequencerTestWorker($sequencer);
    $sequencer->receive($a, [
        'type' => 'presence_join', 'request' => str_repeat('a', 32), 'topic' => 'presence-room',
        'entry' => str_repeat('a', 16).'.'.str_repeat('b', 32), 'deadline' => hrtime(true) + 5_000_000_000,
        'data' => '{"id":"ada"}',
    ]);
    $sequencer->receive($b, sequencerTestPublish(1));
    $sequencer->receive($b, sequencerTestPublish(2));
    $pipe->flush();

    expect($log->head())->toBe(3)
        ->and(array_column($pipe->frames, 'name'))->toBe(['murmur.presence.joined', 'update'])
        ->and(array_slice(array_column($pipe->frames, 'type'), 3, 2))->toBe(['reset', 'presence_result'])
        ->and(array_column($pipe->frames, 'status'))->toBe(['retry'])
        ->and(array_column($pipe->frames, 'request'))->toBe([str_repeat('a', 32)]);
});

it('caps a whisper-only stall and gives reliable frames priority after drain', function () {
    $sequencer = new Sequencer(new BatchLog(30), 2, 8192, 0.0, whisperBytes: 4096);
    [$a, $sender] = sequencerTestWorker($sequencer);
    [$b, $target] = sequencerTestWorker($sequencer);
    $data = "private-room\n".str_repeat('a', 64).'.'.json_encode([
        'private-room', 1, str_repeat('a', 32), 'client-typing', '{"topic":"private-room","whisper":true,"data":true}',
    ], JSON_THROW_ON_ERROR);
    foreach (range(1, 34) as $index) {
        $sequencer->receive($a, ['type' => 'whisper_send', 'request' => sprintf('%032x', $index),
            'data' => $data, 'deadline' => hrtime(true) + 5_000_000_000]);
        $sender->flush();
    }
    $sequencer->checkProgress();
    expect(array_column($sender->frames, 'accepted'))->toBe(array_fill(0, 34, true))
        ->and(array_sum(array_column($sender->frames, 'drops')))->toBe(1)
        ->and(array_column($sender->frames, 'type'))->not->toContain('whisper');
    $sequencer->receive($a, sequencerTestPublish(35));
    $target->flush();
    expect(array_slice(array_column($target->frames, 'type'), 2, 3))->toBe(['whisper', 'batch', 'whisper']);
});

/** Build a legal operation for a distinct presence entry. */
function sequencerPresenceJoin(int $index, ?string $id = null, array $info = []): array
{
    $member = ['id' => $id ?? 'member-'.$index];

    return ['type' => 'presence_join', 'request' => sprintf('%032x', $index), 'topic' => 'presence-room',
        'entry' => str_repeat('b', 16).'.'.sprintf('%032x', $index), 'deadline' => hrtime(true) + 5_000_000_000,
        'data' => json_encode($member + $info, JSON_THROW_ON_ERROR)];
}

/** Build a well-formed whisper request. */
function sequencerWhisper(int $index, string $payload = 'small'): array
{
    $topic = 'private-room';
    $data = json_encode(['topic' => $topic, 'whisper' => true, 'data' => $payload], JSON_THROW_ON_ERROR);

    return ['type' => 'whisper_send', 'request' => sprintf('%032x', $index), 'deadline' => hrtime(true) + 5_000_000_000,
        'data' => $topic."\n".str_repeat('a', 64).'.'.json_encode([$topic, 1, str_repeat('b', 32), 'client-typing', $data], JSON_THROW_ON_ERROR)];
}

it('keeps healthy membership through a detach burst larger than retained history', function () {
    $log = new BatchLog(3);
    $sequencer = new Sequencer($log, 2, 8192, maxMembers: 6);
    [$a, $first] = sequencerTestWorker($sequencer);
    [$b, $second] = sequencerTestWorker($sequencer);
    $survivor = sequencerPresenceJoin(100, 'survivor');
    $sequencer->receive($b, $survivor);
    foreach (range(1, 5) as $index) {
        $sequencer->receive($a, sequencerPresenceJoin($index));
        $first->flush();
        $second->flush();
    }

    $before = count($second->frames);
    $sequencer->detach($a);
    $sequencer->receive($b, sequencerPresenceJoin(101, 'new-member'));
    $sequencer->receive($b, sequencerPresenceJoin(102, 'member-5'));
    $second->flush();
    expect($log->head())->toBe(6)
        ->and(array_slice(array_column($second->frames, 'status'), -2))->toBe(['full', 'joined']);

    foreach (range(1, 5) as $tick) {
        $sequencer->checkProgress();
        $second->flush();
        expect($log->head())->toBe(6 + min($tick, 4));
    }
    expect(array_column(array_slice($second->frames, $before), 'type'))->not->toContain('reset');
    $sequencer->receive($b, $survivor);
    $second->flush();
    expect($log->head())->toBe(10)
        ->and(end($second->frames)['members'])->toBe(['{"id":"survivor"}', '{"id":"member-5"}']);
});

it('refuses entry changes and expired requests without modifying membership', function () {
    $log = new BatchLog(20);
    $sequencer = new Sequencer($log, 2, 8192, maxMembers: 20);
    [$worker, $pipe] = sequencerTestWorker($sequencer);
    $sequencer->receive($worker, sequencerPresenceJoin(1));
    $sequencer->receive($worker, sequencerPresenceJoin(1, 'different'));
    $sequencer->receive($worker, ['deadline' => 0] + sequencerPresenceJoin(1));
    $pipe->flush();

    expect($log->head())->toBe(1)
        ->and(array_count_values(array_column($pipe->frames, 'status')))->toMatchArray(['joined' => 1, 'unavailable' => 2]);
});

it('refuses presence frames when presence is disabled', function () {
    $log = new BatchLog(10);
    $sequencer = new Sequencer($log, 1, 8192);
    [$worker, $pipe] = sequencerTestWorker($sequencer);
    $sequencer->receive($worker, sequencerPresenceJoin(1));
    $pipe->flush();

    expect($log->head())->toBe(0)->and(array_column($pipe->frames, 'status'))->toBe(['unavailable']);
});

it('bounds queued presence replies and refuses joins before mutation', function (int $frameLimit, int $attempts, int $minimum, int $maximum, int $memberLength) {
    $log = new BatchLog(1000);
    $sequencer = new Sequencer($log, 2, $frameLimit, maxMembers: 1000, memberBytes: 512);
    [$worker, $pipe] = sequencerTestWorker($sequencer);
    foreach (range(1, $attempts) as $index) {
        $join = sequencerPresenceJoin($index, 'member-'.$index, ['info' => str_repeat('x', $memberLength)]);
        if ($memberLength === 0) {
            $join['topic'] .= '-'.$index;
        }
        $sequencer->receive($worker, $join);
    }
    $pipe->flush();
    $counts = array_count_values(array_column($pipe->frames, 'status'));
    expect($log->head())->toBeGreaterThanOrEqual($minimum)->toBeLessThanOrEqual($maximum)
        ->and($counts['joined'])->toBe($log->head())
        ->and($counts['unavailable'])->toBe($attempts - $log->head());
})->with([[65536, 270, 256, 256, 0], [5120, 15, 4, 10, 400]]);

it('skips starting workers and drops large whispers only for the saturated destination', function () {
    $sequencer = new Sequencer(new BatchLog(10), 1, 512_000, whisperBytes: 200_000);
    [$a, $sender] = sequencerTestWorker($sequencer);
    [$b, $healthy] = sequencerTestWorker($sequencer, frameLimit: 512_000);
    [$c, $slow] = sequencerTestWorker($sequencer, frameLimit: 512_000);
    $starting = new SequencerTestPipe;
    $sequencer->attach(new Channel(new ThroughStream, $starting), fn () => null);
    foreach (range(1, 4) as $index) {
        $sequencer->receive($a, sequencerWhisper($index, str_repeat('x', 150_000)));
        $healthy->flush();
        $sender->flush();
    }
    $slow->flush();
    $starting->flush();
    expect(array_column($sender->frames, 'drops'))->toBe([0, 0, 1, 1])
        ->and(array_column($sender->frames, 'accepted'))->toBe(array_fill(0, 4, true))
        ->and(array_count_values(array_column($healthy->frames, 'type'))['whisper'])->toBe(4)
        ->and(array_count_values(array_column($slow->frames, 'type'))['whisper'])->toBe(2)
        ->and(array_column($starting->frames, 'type'))->not->toContain('whisper');
});

it('queues blocked admissions and refuses malformed, oversized and expired whispers', function () {
    $sequencer = new Sequencer(new BatchLog(10), 1, 8192, whisperBytes: 1024);
    [$a, $sender] = sequencerTestWorker($sequencer);
    [$b, $recipient] = sequencerTestWorker($sequencer);
    $sequencer->receive($a, sequencerWhisper(1));
    $sequencer->receive($a, ['data' => 'invalid'] + sequencerWhisper(2));
    $sequencer->receive($a, sequencerWhisper(3, str_repeat('x', 1024)));
    $sequencer->receive($a, ['deadline' => 0] + sequencerWhisper(4));
    $sender->flush();
    $recipient->flush();
    expect(array_column($sender->frames, 'accepted'))->toBe([true, false, false, false])
        ->and(array_count_values(array_column($recipient->frames, 'type'))['whisper'])->toBe(1);
});

it('starts a fresh stall window when reliable traffic queues behind a whisper', function (string $traffic) {
    $killed = false;
    $log = new BatchLog(10);
    $pipe = new SequencerTestPipe;
    $output = new WorkerOutput(new Channel(new ThroughStream, $pipe), $log, function () use (&$killed): void {
        $killed = true;
    });
    $pipe->flush();
    $output->ready();
    $output->queueWhisper(Channel::encode(['type' => 'whisper', 'data' => 'example']));
    $output->pump();
    $now = hrtime(true) + 5_000_000_000;
    $output->checkProgress($now, 1);
    expect($killed)->toBeFalse();

    match ($traffic) {
        'batch' => $log->append(sequencerTestPublish(1)),
        'relay' => $output->relay(['type' => 'relay_call']),
        'publish' => $output->mark(0, ['type' => 'published'], true),
        'publish refusal' => $output->reject(str_repeat('a', 32)),
        'presence refusal' => $output->rejectPresence(str_repeat('a', 32)),
        'barrier' => $output->mark(0, ['type' => 'barrier_done']),
    };
    $output->checkProgress($now, 1);
    expect($killed)->toBeFalse();
    $output->checkProgress($now + 1_000_000_000, 1);
    expect($killed)->toBeTrue();
})->with(['batch', 'relay', 'publish', 'publish refusal', 'presence refusal', 'barrier']);

it('reports a busy whisper relay promptly when its local pipe or supervisor is saturated', function () {
    $pipe = new SequencerTestPipe;
    $channel = new Channel(new ThroughStream, $pipe);
    $channel->limitBacklog(8192);
    $relay = new ChannelSubscriptionRelay($channel, new StreamSelectLoop);
    $node = str_repeat('b', 16);
    $request = ['type' => 'whisper'];
    $pending = $relay->send($node, $request, 2);
    $relay->receive(['type' => 'relay_result', 'request' => $pipe->frames[0]['request'], 'node' => $node,
        'body' => null, 'busy' => true]);
    $channel->limitBacklog(1);
    $replies = [];
    foreach ([$pending, $relay->send($node, $request, 2)] as $reply) {
        $reply->then(function ($result) use (&$replies): void {
            $replies[] = $result;
        });
    }

    expect($replies)->toBe(array_fill(0, 2, ChannelSubscriptionRelay::WHISPER_UNAVAILABLE));
});

it('drops the oldest presence refusals without disconnecting the worker', function () {
    $log = new BatchLog(100);
    $sequencer = new Sequencer($log, 2, 8192, maxMembers: 10);
    [$worker, $pipe] = sequencerTestWorker($sequencer);
    $sequencer->receive($worker, sequencerPresenceJoin(1, 'ada'));

    foreach (range(2, 2051) as $index) {
        $sequencer->receive($worker, ['deadline' => 0] + sequencerPresenceJoin($index));
    }

    $pipe->flush();
    $refusals = array_filter($pipe->frames, fn (array $frame) => ($frame['status'] ?? null) === 'unavailable');
    expect($pipe->isWritable())->toBeTrue()
        ->and(array_column($refusals, 'request'))->toBe(array_map(fn (int $index) => sprintf('%032x', $index), range(4, 2051)))
        ->and($log->head())->toBe(1);
});

it('drops the oldest publish refusals without disconnecting the worker', function () {
    $log = new BatchLog(100);
    $sequencer = new Sequencer($log, 2, 8192);
    [$worker, $pipe] = sequencerTestWorker($sequencer);
    $sequencer->receive($worker, sequencerTestPublish(1));

    foreach (range(2, 2051) as $index) {
        $sequencer->receive($worker, sequencerTestPublish($index, 0));
    }

    $pipe->flush();
    $refusals = array_filter($pipe->frames, fn (array $frame) => ($frame['type'] ?? null) === 'rejected');
    expect($pipe->isWritable())->toBeTrue()
        ->and(array_column($refusals, 'request'))->toBe(array_map(fn (int $index) => sprintf('%032x', $index), range(4, 2051)))
        ->and($log->head())->toBe(1);
});

it('releases a departed worker as fast as the slowest ready worker allows', function () {
    $log = new BatchLog(100);
    $sequencer = new Sequencer($log, 2, 8192, maxMembers: 100);
    [$a, $first] = sequencerTestWorker($sequencer);
    [, $second] = sequencerTestWorker($sequencer);
    foreach (range(1, 80) as $index) {
        $sequencer->receive($a, sequencerPresenceJoin($index));
        $first->flush();
        $second->flush();
    }

    $before = count($second->frames);
    $sequencer->detach($a);
    $sequencer->checkProgress();
    expect($log->head())->toBe(130);

    $sequencer->checkProgress();
    expect($log->head())->toBe(155);

    $second->flush();
    $sequencer->checkProgress();
    $second->flush();
    expect($log->head())->toBe(160)
        ->and(array_column(array_slice($second->frames, $before), 'type'))->toBe(array_fill(0, 80, 'batch'));
});

it('measures the room behind a cursor without counting its own batch', function () {
    $log = new BatchLog(10);
    $batch = fn (array $topics) => ['topics' => $topics, 'name' => 'update', 'data' => 'null'];
    $log->append($batch(['a', 'b', 'c', 'd']));
    $log->append($batch(['a']));
    expect([$log->room(0), $log->room(1), $log->room(2)])->toBe([8, 9, 10]);

    foreach (range(1, 8) as $index) {
        $log->append($batch(['a']));
    }
    expect($log->start()[0])->toBe(0)
        ->and($log->room(0))->toBe(0);
    $log->append($batch(['a']));
    expect($log->start()[0])->toBe(1)
        ->and($log->room(0))->toBe(10);
});

it('counts retained events instead of batches when sizing releases', function () {
    $log = new BatchLog(100);
    $sequencer = new Sequencer($log, 2, 8192, maxMembers: 100);
    [$a, $first] = sequencerTestWorker($sequencer);
    [, $second] = sequencerTestWorker($sequencer);
    foreach (range(1, 60) as $index) {
        $sequencer->receive($a, sequencerPresenceJoin($index));
        $first->flush();
        $second->flush();
    }
    foreach (range(1, 50) as $index) {
        $sequencer->receive($a, ['topics' => ['news', 'sports']] + sequencerTestPublish(1000 + $index));
        $first->flush();
        $second->flush();
    }

    $sequencer->detach($a);
    $sequencer->checkProgress();
    expect($log->head())->toBe(110 + 50);
});

it('caps the frames written for releases per tick across workers', function () {
    $log = new BatchLog(100);
    $sequencer = new class($log, 2, 8192, maxMembers: 100) extends Sequencer
    {
        protected const RELEASE_WRITES = 9;
    };
    [$a, $first] = sequencerTestWorker($sequencer);
    [, $second] = sequencerTestWorker($sequencer);
    [, $third] = sequencerTestWorker($sequencer);
    foreach (range(1, 20) as $index) {
        $sequencer->receive($a, sequencerPresenceJoin($index));
        $first->flush();
        $second->flush();
        $third->flush();
    }

    $sequencer->detach($a);
    $sequencer->checkProgress();
    expect($log->head())->toBe(20 + 4);
});

it('ignores starting workers and bounds a release by half of the retained history', function () {
    $log = new BatchLog(20);
    $sequencer = new Sequencer($log, 2, 8192, maxMembers: 100);
    [$a, $first] = sequencerTestWorker($sequencer);
    foreach (range(1, 20) as $index) {
        $sequencer->receive($a, sequencerPresenceJoin($index));
        $first->flush();
    }
    $starting = new SequencerTestPipe;
    $sequencer->attach(new Channel(new ThroughStream, $starting, 65_537), fn () => throw new LogicException('Unexpected kill'));

    $sequencer->detach($a);
    $sequencer->checkProgress();
    expect($log->head())->toBe(20 + 10);
});

it('keeps releasing past a ready worker that stopped draining and resets only that worker', function () {
    $log = new BatchLog(16);
    $sequencer = new Sequencer($log, 2, 8192, maxMembers: 100);
    [$a, $first] = sequencerTestWorker($sequencer);
    [, $healthy] = sequencerTestWorker($sequencer);
    [, $blocked] = sequencerTestWorker($sequencer);
    foreach (range(1, 40) as $index) {
        $sequencer->receive($a, sequencerPresenceJoin($index));
        $first->flush();
        $healthy->flush();
        $blocked->flush();
    }

    $before = [count($healthy->frames), count($blocked->frames)];
    $sequencer->detach($a);
    foreach (range(1, 12) as $tick) {
        $sequencer->checkProgress();
        $healthy->flush();
    }
    $blocked->flush();

    expect($log->head())->toBe(80)
        ->and(array_column(array_slice($healthy->frames, $before[0]), 'type'))->toBe(array_fill(0, 40, 'batch'))
        ->and(array_column(array_slice($blocked->frames, $before[1]), 'type'))->toContain('reset');
});

it('prioritizes only the bounded whisper results over queued batches and deliveries', function () {
    $sequencer = new Sequencer(new BatchLog(100), 2, 8192, whisperBytes: 4096);
    [$a, $sender] = sequencerTestWorker($sequencer);
    [$b, $target] = sequencerTestWorker($sequencer);

    $sequencer->receive($b, sequencerTestPublish(1));
    $sequencer->receive($b, sequencerTestPublish(2));
    $sequencer->receive($b, sequencerWhisper(100));
    $target->flush();
    foreach (range(1, 33) as $index) {
        $sequencer->receive($a, sequencerWhisper($index));
    }

    $sender->flush();
    $target->flush();
    expect(array_slice(array_column($sender->frames, 'type'), 3))->toBe([
        ...array_fill(0, 32, 'whisper_result'), 'batch', 'whisper',
    ])->and(array_count_values(array_column($target->frames, 'type'))['whisper'])->toBe(32);
});

it('reserves independent supervisor marker slots for publishes and presence', function () {
    $log = new BatchLog(2000);
    $sequencer = new Sequencer($log, 2, 8192, maxMembers: 20);
    [$worker, $pipe] = sequencerTestWorker($sequencer);
    $sequencer->receive($worker, sequencerPresenceJoin(1, 'ada'));
    foreach (range(2, 1026) as $index) {
        $sequencer->receive($worker, sequencerTestPublish($index));
    }
    $sequencer->receive($worker, sequencerPresenceJoin(1027, 'ben'));

    $pipe->flush();
    expect(array_count_values(array_column($pipe->frames, 'type')))->toMatchArray([
        'reset' => 1, 'caught_up' => 1, 'batch' => 1026, 'published' => 1024,
        'rejected' => 1, 'presence_result' => 2,
    ])->and(array_column($pipe->frames, 'status'))->toBe(['joined', 'joined']);
});

it('reports expiry of routed whispers separately from a missing or detached owner', function () {
    $sequencer = new Sequencer(new BatchLog(10), 2, 8192);
    [$origin, $pipe] = sequencerTestWorker($sequencer);
    [$owner] = sequencerTestWorker($sequencer);
    $node = str_repeat('a', 16);
    $request = ['type' => 'relay_send', 'node' => $node, 'body' => ['type' => 'whisper']];
    $send = fn (int $index, int $deadline) => $sequencer->receive($origin, $request + [
        'request' => sprintf('%032x', $index), 'deadline' => $deadline,
    ]);

    $send(1, hrtime(true) + 5_000_000_000);
    $sequencer->receive($owner, ['type' => 'register', 'node' => $node]);
    $send(2, hrtime(true) + 100_000_000);
    $send(3, hrtime(true) + 5_000_000_000);
    $loop = new StreamSelectLoop;
    $loop->addTimer(0.15, $sequencer->checkProgress(...));
    $loop->run();
    $sequencer->detach($owner);
    $pipe->flush();

    $results = array_values(array_filter($pipe->frames, fn (array $frame) => $frame['type'] === 'relay_result'));
    expect(array_column($results, 'request'))->toBe(array_map(fn (int $index) => sprintf('%032x', $index), [1, 2, 3]))
        ->and(array_column($results, 'busy'))->toBe([false, true, false]);
});

it('times out forwarded whispers independently of subscription changes', function () {
    $pipe = new ThroughStream;
    $input = new ThroughStream;
    $loop = new StreamSelectLoop;
    $relay = new ChannelSubscriptionRelay(new Channel($input, $pipe), $loop);
    $node = str_repeat('a', 16);
    $frames = [];
    $pipe->on('data', function (string $frame) use (&$frames): void {
        $frames[] = json_decode($frame, true, flags: JSON_THROW_ON_ERROR);
    });

    $first = $relay->send($node, ['type' => 'whisper'], 0.1);
    foreach (range(2, 32) as $index) {
        $relay->send($node, ['type' => 'whisper'], 5);
    }
    expect(await($relay->send($node, ['type' => 'whisper'], 5)))
        ->toBe(ChannelSubscriptionRelay::WHISPER_UNAVAILABLE);
    $relay->send($node, ['type' => 'replace'], 5);
    $value = null;
    $first->then(function ($result) use (&$value, $loop): void {
        $value = $result;
        $loop->stop();
    });
    $loop->run();

    expect($value)->toBe(ChannelSubscriptionRelay::WHISPER_UNAVAILABLE)
        ->and($frames)->toHaveCount(33)
        ->and(end($frames)['body'])->toBe(['type' => 'replace']);
    $input->close();
});

it('records one slow whisper drop per saturated destination in the sender metrics', function () {
    $sequencer = new Sequencer(new BatchLog(10), 1, 8192, whisperBytes: 4096);
    $input = new ThroughStream;
    $output = new ThroughStream;
    $worker = new Channel($input, $output);
    $log = new ReplicaEventLog(10);
    $loop = new StreamSelectLoop;
    $fanout = new ChannelWhisperFanout(new WorkerBus($worker, $loop, $log));
    $server = new Server(new ServerConfig('test-secret-with-at-least-32-bytes', clientEvents: true), $log, $loop, whisperFanout: $fanout);
    $fanout->startFanout(str_repeat('a', 16), fn () => null);

    $supervisor = new Channel($output, $input);
    $sender = $sequencer->attach($supervisor, fn () => null);
    $supervisor->receive(fn (array $message) => $sequencer->receive($sender, $message));
    $worker->send(['type' => 'ready']);
    sequencerTestWorker($sequencer);
    sequencerTestWorker($sequencer);
    [, $healthy] = sequencerTestWorker($sequencer);

    $data = sequencerWhisper(1)['data'];
    foreach (range(1, 33) as $index) {
        expect(await($fanout->broadcast($data, 2)))->toBe(1);
        $healthy->flush();
    }
    expect($server->metrics()->value('murmur_whispers_dropped_total', ['reason' => 'slow']))->toBeNull();
    expect(await($fanout->broadcast($data, 2)))->toBe(1)
        ->and($server->metrics()->toPrometheus())->toContain('murmur_whispers_dropped_total{reason="slow"} 2'."\n");
});
