<?php

use Arttecs\Murmur\Server\Process\Channel;
use Arttecs\Murmur\Server\Process\WorkerProtocol;
use React\Stream\ThroughStream;

it('decodes split and batched messages', function () {
    $input = new ThroughStream;
    $output = new ThroughStream;
    $channel = new Channel($input, $output);
    $messages = [];
    $channel->receive(function (array $message) use (&$messages): void {
        $messages[] = $message;
    });

    $input->write('{"type":');
    expect($messages)->toBe([]);
    $input->write("\"ready\"}\n{\"type\":\"next\"}\n{\"type\":");
    expect($messages)->toBe([['type' => 'ready'], ['type' => 'next']]);
    $input->write("\"last\"}\n");
    expect($messages)->toBe([['type' => 'ready'], ['type' => 'next'], ['type' => 'last']]);
});

it('closes both streams when a line exceeds 64 KiB', function (string $suffix) {
    $input = new ThroughStream;
    $output = new ThroughStream;
    $channel = new Channel($input, $output);
    $overflows = 0;
    $closed = false;
    $channel->receive(
        fn () => throw new LogicException('Unexpected message'),
        function () use (&$overflows): void {
            $overflows++;
        },
    );
    $channel->onClose(function () use (&$closed): void {
        $closed = true;
    });

    $input->write(str_repeat('a', 65_536));
    expect($closed)->toBeFalse();
    $input->write($suffix);
    expect($closed)->toBeTrue()
        ->and($output->isWritable())->toBeFalse()
        ->and($overflows)->toBe(1);
})->with(['incomplete line' => ['a'], 'complete line' => ["a\n"]]);

it('rejects inherited descriptors that are regular files', function () {
    $code = <<<'CODE'
        require 'vendor/autoload.php';

        try {
            \Arttecs\Murmur\Server\Process\Channel::inherited(new \React\EventLoop\StreamSelectLoop);
        } catch (RuntimeException $error) {
            fwrite(STDOUT, $error->getMessage());
        }
        CODE;
    $process = proc_open([PHP_BINARY, '-r', $code], [
        1 => ['pipe', 'w'],
        3 => ['file', __FILE__, 'r'],
        4 => ['file', '/dev/null', 'w'],
    ], $pipes, dirname(__DIR__, 2));

    try {
        expect(stream_get_contents($pipes[1]))->toContain('requires pipes on descriptors 3 and 4');
    } finally {
        fclose($pipes[1]);
        proc_close($process);
    }
})->skip(PHP_OS_FAMILY === 'Windows');

it('reads a length-prefixed raw payload at the exact frame limit and rejects excess bytes', function () {
    $input = new ThroughStream;
    $output = new ThroughStream;
    $wire = Channel::encode(['type' => 'batch', 'data' => "{\n\"word\":\"日本\"\n}"]);
    $channel = new Channel($input, $output, strlen($wire));
    $messages = [];
    $channel->receive(function (array $message) use (&$messages): void {
        $messages[] = $message;
    });

    foreach (str_split($wire, 3) as $bytes) {
        $input->write($bytes);
    }
    expect(array_column($messages, 'data'))->toBe(["{\n\"word\":\"日本\"\n}"])
        ->and($channel->send(['type' => 'batch', 'data' => str_repeat('x', strlen($wire))]))->toBeFalse()
        ->and($channel->writable())->toBeTrue();

    $input->write('{"type":"batch","bytes":'.strlen($wire)."}\n");
    expect($channel->writable())->toBeFalse();
});

it('closes on a truncated payload instead of skipping the remaining bytes', function () {
    $input = new ThroughStream;
    $channel = new Channel($input, new ThroughStream);
    $messages = [];
    $channel->receive(function (array $message) use (&$messages): void {
        $messages[] = $message['type'];
    });

    $input->write("{\"type\":\"batch\",\"bytes\":1}\ntrue\n{\"type\":\"next\"}\n");
    expect($channel->writable())->toBeFalse()
        ->and($messages)->toBe(['batch']);
});

it('stops dispatching buffered frames when the receiver closes the channel', function () {
    $input = new ThroughStream;
    $channel = new Channel($input, new ThroughStream);
    $messages = [];
    $channel->receive(function (array $message) use ($channel, &$messages): void {
        $messages[] = $message['type'];
        $channel->close();
    });

    $input->write("{\"type\":\"first\"}\n{\"type\":\"second\"}\n");
    expect($messages)->toBe(['first']);
});

it('fits a relay envelope with maximum escaped topic names, spare grants and presence members', function (int $memberBytes) {
    $limit = 100;
    $topics = array_map(fn (int $index): string => str_repeat('\\', 197).sprintf('%03d', $index), range(0, 3 * $limit - 1));
    $grants = array_map(fn (string $topic): array => ['topics' => [$topic], 'expires_at' => PHP_FLOAT_MAX, 'member' => str_repeat('"', $memberBytes)], $topics);
    $frame = Channel::encode([
        'type' => 'relay_send',
        'request' => str_repeat('a', 32),
        'node' => str_repeat('b', 16),
        'deadline' => PHP_INT_MAX,
        'body' => ['topics' => array_slice($topics, 0, $limit), 'grants' => $grants],
    ]);

    expect(strlen($frame))->toBeLessThanOrEqual(WorkerProtocol::frameLimit(64, 1, $limit, $memberBytes, 100, 4096));
})->with([0, 2048, 65536]);

it('fits maximally escaped presence snapshots, joins and raw whisper payloads', function () {
    $memberBytes = 2048;
    $members = 1000;
    $whisperBytes = 600_000;
    $member = json_encode(['id' => 'member', 'info' => str_repeat('"', ($memberBytes - 26) / 2)], JSON_THROW_ON_ERROR);
    $snapshotLimit = WorkerProtocol::frameLimit(64, 1, 1, $memberBytes, $members, 64);
    $whisperLimit = WorkerProtocol::frameLimit($whisperBytes, 1, 1, $memberBytes, 0, $whisperBytes);
    $body = '{"topic":"private-room","event":"client-typing","data":"'.str_repeat('\"', ($whisperBytes - 58) / 2).'"}';
    $requestData = json_decode($body, true, flags: JSON_THROW_ON_ERROR);
    $envelope = json_encode(['topic' => $requestData['topic'], 'whisper' => true, 'data' => $requestData['data']], JSON_THROW_ON_ERROR);
    $wire = "private-room\n".str_repeat('a', 64).'.'.json_encode(['private-room', 1, str_repeat('a', 32), 'client-typing', $envelope], JSON_THROW_ON_ERROR);
    $request = str_repeat('f', 32);
    $topic = 'presence-'.str_repeat('"', 191);

    expect(strlen($body))->toBe($whisperBytes)
        ->and(WorkerProtocol::validWhisper($wire))->toBeTrue()
        ->and(strlen($wire))->toBeLessThanOrEqual(WorkerProtocol::whisperLimit($whisperBytes, $memberBytes))
        ->and(strlen($member))->toBeGreaterThan($memberBytes - 10)
        ->and(strlen(Channel::encode(['type' => 'presence_result', 'request' => $request, 'status' => 'joined',
            'position' => '999999999999999999-999999999999999999', 'members' => array_fill(0, $members, $member)])))
        ->toBeLessThanOrEqual($snapshotLimit)
        ->and(strlen(Channel::encode(['type' => 'presence_join', 'request' => $request, 'topic' => $topic,
            'entry' => str_repeat('f', 16).'.'.$request, 'deadline' => PHP_INT_MAX, 'data' => $member])))
        ->toBeLessThanOrEqual(WorkerProtocol::frameLimit(64, 1, 1, $memberBytes, 1, 64))
        ->and(strlen(Channel::encode(['type' => 'whisper_send', 'request' => $request, 'deadline' => PHP_INT_MAX,
            'data' => $wire])))
        ->toBeLessThanOrEqual($whisperLimit);
});

it('accepts a snapshot only in the supervisor-to-worker direction', function () {
    $inbound = WorkerProtocol::frameLimit(64, 1, 1, 2048, 0, 64);
    $outbound = WorkerProtocol::frameLimit(64, 1, 1, 2048, 1000, 64);
    $supervisorInput = new ThroughStream;
    $workerInput = new ThroughStream;
    $supervisor = new Channel($supervisorInput, $workerInput, $inbound, $outbound);
    $worker = new Channel($workerInput, $supervisorInput, $outbound, $inbound);
    $snapshot = ['type' => 'presence_result', 'status' => 'joined', 'members' => array_fill(0, 1000, json_encode(['id' => str_repeat('x', 100)]))];
    $received = [];
    $worker->receive(function (array $message) use (&$received): void {
        $received[] = $message;
    });
    $supervisor->receive(function (array $message): void {
        throw new LogicException('Supervisor admitted an oversized frame.');
    });
    expect($supervisor->send($snapshot))->toBeTrue()
        ->and($received)->toBe([$snapshot])
        ->and($worker->send($snapshot))->toBeFalse();
    $supervisorInput->write(Channel::encode($snapshot));
    expect($supervisor->writable())->toBeFalse();
});

it('budgets the payload expansion and fixed overhead for a signed whisper', function () {
    expect(WorkerProtocol::whisperLimit(100_000, 512))->toBe(802_048)
        ->and(WorkerProtocol::frameLimit(64, 1, 1, 512, 0, 100_000))->toBe(806_144);
});
