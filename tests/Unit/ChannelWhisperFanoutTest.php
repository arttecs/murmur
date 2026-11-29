<?php

use Arttecs\Murmur\Server\Log\ReplicaEventLog;
use Arttecs\Murmur\Server\Process\Channel;
use Arttecs\Murmur\Server\Process\WorkerBus;
use Arttecs\Murmur\Server\Relay\ChannelWhisperFanout;
use Arttecs\Murmur\Server\Relay\WhisperFanout;
use React\EventLoop\StreamSelectLoop;
use React\Stream\ThroughStream;

use function React\Async\await;

it('delivers channel fan-out through the listener and reports admission backpressure', function () {
    $input = new ThroughStream;
    $output = new ThroughStream;
    $fanout = new ChannelWhisperFanout(new WorkerBus(new Channel($input, $output), new StreamSelectLoop, new ReplicaEventLog(10)));
    expect($fanout)->toBeInstanceOf(WhisperFanout::class)->and($fanout->canPublish())->toBeFalse();

    $messages = [];
    $fanout->startFanout(str_repeat('a', 16), function (string $message) use (&$messages): void {
        $messages[] = $message;
    });
    $accepted = true;
    $output->on('data', function (string $frame) use ($input, &$accepted): void {
        $request = json_decode(explode("\n", $frame, 2)[0], true)['request'];
        $input->write(Channel::encode(['type' => 'whisper_result', 'request' => $request, 'accepted' => $accepted]));
    });
    $input->write(Channel::encode(['type' => 'whisper', 'data' => 'remote']));
    expect(await($fanout->broadcast('local', 1.0)))->toBe(1);
    $accepted = false;
    expect(await($fanout->broadcast('dropped', 1.0)))->toBe(0)
        ->and($fanout->canPublish())->toBeFalse();
    $fanout->close();
    $input->write(Channel::encode(['type' => 'whisper', 'data' => 'closed']));
    expect($messages)->toBe(['remote', 'local']);
});

it('enforces pending whisper count and byte budgets independently', function (int $bytes, int $expected) {
    $input = new ThroughStream;
    $output = new ThroughStream;
    $bus = new WorkerBus(new Channel($input, $output, 512_000), new StreamSelectLoop, new ReplicaEventLog(10));
    $frames = 0;
    $output->on('data', function () use (&$frames): void {
        $frames++;
    });
    foreach (range(1, 33) as $index) {
        $bus->whisper(str_repeat('x', $bytes), 1);
    }
    expect($frames)->toBe($expected);
    $input->close();
})->with([[10, 32], [150_000, 1]]);

it('keeps a reserve for reliable traffic on the worker pipe', function () {
    $input = new ThroughStream;
    $output = new ThroughStream;
    $channel = new Channel($input, $output);
    $bus = new WorkerBus($channel, new StreamSelectLoop, new ReplicaEventLog(10), outboundBytes: 270_000);
    $output->pause();
    $channel->send(['type' => 'filler', 'data' => str_repeat('x', 7800)]);

    expect($channel->canSend(512))->toBeTrue()
        ->and($channel->canSendWithReserve(512, 262_144))->toBeFalse()
        ->and(await($bus->whisper(str_repeat('x', 512), 2)))->toBe(0)
        ->and($channel->send(['type' => 'barrier']))->toBeTrue();
    $input->close();
});
