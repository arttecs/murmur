<?php

use Arttecs\Murmur\Server\Process\Channel;
use React\Stream\ThroughStream;

it('decodes split and batched messages and ignores invalid JSON', function () {
    $input = new ThroughStream;
    $output = new ThroughStream;
    $channel = new Channel($input, $output);
    $messages = [];
    $channel->receive(function (array $message) use (&$messages): void {
        $messages[] = $message;
    });

    $input->write('{"type":');
    expect($messages)->toBe([]);
    $input->write("\"ready\"}\ninvalid JSON\n{\"type\":\"next\"}\n{\"type\":");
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
