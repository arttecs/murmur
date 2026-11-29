<?php

use Arttecs\Murmur\Server\Connection;
use Arttecs\Murmur\Server\Http\DirectSseWriter;
use Arttecs\Murmur\Server\Http\HeldConnection;
use Arttecs\Murmur\Server\Sse\Frame;
use React\EventLoop\StreamSelectLoop;
use React\Socket\Connection as TcpConnection;

/** Open a real loopback socket pair. */
function directSsePair(): array
{
    $listener = stream_socket_server('tcp://127.0.0.1:0');
    $peer = stream_socket_client('tcp://'.stream_socket_get_name($listener, false));
    $resource = stream_socket_accept($listener);
    fclose($listener);
    stream_set_blocking($peer, false);

    if (function_exists('socket_import_stream')) {
        socket_set_option(socket_import_stream($resource), SOL_SOCKET, SO_SNDBUF, 8192);
    }

    return [$resource, $peer];
}

it('closes a blocked TCP subscriber when unsent bytes exceed the configured limit', function () {
    [$resource, $peer] = directSsePair();
    $loop = new StreamSelectLoop;
    $socket = new TcpConnection($resource, $loop);
    $writer = new DirectSseWriter($socket, $loop, false, 4096);
    $connection = new Connection($writer, 4096);
    $reason = null;
    $connection->onClose(function (string $value) use (&$reason): void {
        $reason = $value;
    });

    try {
        $frame = str_repeat('x', 1024);
        for ($index = 0; $index < 16384 && $writer->bufferedBytes() === 0; $index++) {
            $connection->send($frame);
        }

        expect($writer->bufferedBytes())->toBeGreaterThan(0);
        $pending = $writer->bufferedBytes();
        $connection->sendWhisper(str_repeat('w', 4096));
        expect($writer->bufferedBytes())->toBe($pending);

        $connection->send(str_repeat('x', 3072 - $pending));
        $connection->sendWhisper('must be dropped');
        expect($writer->bufferedBytes())->toBe(3072);

        $connection->send($frame);
        expect($writer->bufferedBytes())->toBe(4096)
            ->and($connection->isClosed())->toBeFalse();
        $connection->send($frame);
        expect($reason)->toBe('slow_consumer')
            ->and($writer->bufferedBytes())->toBe(0);
    } finally {
        $socket->close();
        fclose($peer);
    }
});

it('flushes every queued TCP byte in order when the reader resumes', function () {
    [$resource, $peer] = directSsePair();
    $loop = new StreamSelectLoop;
    $socket = new TcpConnection($resource, $loop);
    $writer = new DirectSseWriter($socket, $loop, true, 65536);
    $connection = new HeldConnection($writer, 65536, loop: $loop);
    $connection->release();
    $attached = Frame::attached(null);
    $sent = dechex(strlen($attached))."\r\n".$attached."\r\n";
    $received = '';
    $drains = 0;
    $writer->on('drain', function () use (&$drains): void {
        $drains++;
    });

    try {
        for ($index = 0; $index < 16384 && $writer->bufferedBytes() < 32768; $index++) {
            $frame = str_pad((string) $index, 1024, 'x');
            $writer->write($frame);
            $sent .= "400\r\n".$frame."\r\n";
        }

        expect($writer->bufferedBytes())->toBeGreaterThanOrEqual(32768);
        $presence = "event: murmur.presence.members\ndata: {}\n\n";
        $connection->queuePresence('presence-news', function () use ($connection, $presence): bool {
            return $connection->writePresenceChunk('presence-news', $presence);
        }, strlen($presence));
        expect($connection->queuedPresenceBytes())->toBe(strlen($presence));
        $sent .= dechex(strlen($presence))."\r\n".$presence."\r\n";
        $loop->addReadStream($peer, function ($peer) use (&$received, $sent, $loop): void {
            $received .= fread($peer, 65536);
            if (strlen($received) >= strlen($sent)) {
                $loop->stop();
            }
        });
        $loop->addTimer(3, $loop->stop(...));
        $loop->run();

        expect($received)->toBe($sent)->and($drains)->toBe(1)
            ->and($writer->bufferedBytes())->toBe(0)
            ->and($connection->queuedPresenceBytes())->toBe(0);
    } finally {
        $loop->removeReadStream($peer);
        $socket->close();
        fclose($peer);
    }
});
