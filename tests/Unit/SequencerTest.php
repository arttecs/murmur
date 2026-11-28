<?php

use Arttecs\Murmur\Server\Process\BatchLog;
use Arttecs\Murmur\Server\Process\Channel;
use Arttecs\Murmur\Server\Process\Sequencer;
use Arttecs\Murmur\Server\Relay\ChannelSubscriptionRelay;
use Evenement\EventEmitter;
use React\EventLoop\StreamSelectLoop;
use React\Stream\ThroughStream;
use React\Stream\WritableStreamInterface;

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
function sequencerTestWorker(Sequencer $sequencer, ?Closure $kill = null): array
{
    $input = new ThroughStream;
    $pipe = new SequencerTestPipe;
    $channel = new Channel($input, $pipe);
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

it('prioritizes relay traffic and reports busy for queue overflow and unencodable envelopes', function () {
    $log = new BatchLog(100);
    $sequencer = new Sequencer($log, 2, 8192);
    [$origin, $originPipe, $input] = sequencerTestWorker($sequencer);
    [$target, $targetPipe] = sequencerTestWorker($sequencer);
    $node = str_repeat('b', 16);
    $sequencer->receive($target, ['type' => 'register', 'node' => $node]);
    $sequencer->receive($origin, sequencerTestPublish(1));
    $sequencer->receive($origin, sequencerTestPublish(2));
    $input->write('{"type":"relay_send","request":"'.str_repeat('a', 32).'","node":"'.$node.'","deadline":'.(hrtime(true) + 4_000_000_000).',"body":{"value":1e400}}'."\n");
    for ($index = 1; $index <= 65; $index++) {
        $sequencer->receive($origin, [
            'type' => 'relay_send', 'request' => sprintf('%032x', $index),
            'node' => $node, 'body' => ['rev' => $index], 'deadline' => hrtime(true) + 4_000_000_000,
        ]);
    }
    $originPipe->flush();
    $targetPipe->flush();

    expect(array_column($originPipe->frames, 'busy'))->toBe([true, true])
        ->and(array_column(array_slice($targetPipe->frames, 3, 64), 'type'))->toBe(array_fill(0, 64, 'relay_call'))
        ->and($targetPipe->frames[67]['type'])->toBe('batch');
});

it('spares an idle worker and gives a blocked worker time to drain after a late monitor tick', function () {
    $sequencer = new Sequencer(new BatchLog(4), 2, 8192, 0.01);
    $killed = 0;
    $kill = function () use (&$killed): void {
        $killed++;
    };
    [$idle, $idlePipe] = sequencerTestWorker($sequencer, $kill);
    [$blocked] = sequencerTestWorker($sequencer, $kill);
    $sequencer->receive($blocked, sequencerTestPublish(1));
    $idlePipe->flush();

    (new ReflectionProperty($sequencer, 'lastCheck'))->setValue($sequencer, hrtime(true) - 1_000_000_000);
    $sequencer->checkProgress();
    expect($killed)->toBe(0);
    $sequencer->checkProgress();
    expect($killed)->toBe(0);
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
