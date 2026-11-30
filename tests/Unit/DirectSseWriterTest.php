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

        expect($received)->toBe($sent)->and($drains)->toBeGreaterThanOrEqual(1)
            ->and($writer->bufferedBytes())->toBe(0)
            ->and($connection->queuedPresenceBytes())->toBe(0);
    } finally {
        $loop->removeReadStream($peer);
        $socket->close();
        fclose($peer);
    }
});

it('closes a reset socket without forwarding write warnings', function (bool $queued) {
    if (! function_exists('socket_import_stream')) {
        $this->markTestSkipped('TCP reset requires ext-sockets.');
    }

    [$resource, $peer] = directSsePair();
    $loop = new StreamSelectLoop;
    $socket = new TcpConnection($resource, $loop);
    $writer = new DirectSseWriter($socket, $loop, true, 65536);
    $connection = new Connection($writer, 65536);
    $reason = null;
    $connection->onClose(function (string $value) use (&$reason): void {
        $reason = $value;
    });
    $warnings = [];

    try {
        if ($queued) {
            $writer->deferFinalWrite();
            $writer->write('payload');
            expect($writer->bufferedBytes())->toBe(strlen("7\r\npayload\r\n"));
        }

        socket_set_option(socket_import_stream($peer), SOL_SOCKET, SO_LINGER, ['l_onoff' => 1, 'l_linger' => 0]);
        fclose($peer);
        $read = [$resource];
        $write = $except = null;
        expect(stream_select($read, $write, $except, 2))->toBe(1);

        set_error_handler(function (int $severity, string $message) use (&$warnings): bool {
            $warnings[] = $message;

            return true;
        });
        try {
            $flush = new ReflectionMethod($writer, 'flush');
            for ($attempt = 0; $attempt < 1000 && ! $connection->isClosed(); $attempt++) {
                if ($queued) {
                    $flush->invoke($writer);
                } else {
                    $connection->send('payload');
                }
            }
        } finally {
            restore_error_handler();
        }

        expect($warnings)->toBe([])
            ->and($reason)->toBe('client')
            ->and($writer->bufferedBytes())->toBe(0)
            ->and($socket->isWritable())->toBeFalse();
    } finally {
        $socket->close();
        if (is_resource($peer)) {
            fclose($peer);
        }
    }
})->with(['immediate write' => false, 'write watcher flush' => true]);

it('queues the final chunked frame until the writable turn and flushes it in order', function (bool $pending) {
    [$resource, $peer] = directSsePair();
    $loop = new StreamSelectLoop;
    $socket = new TcpConnection($resource, $loop);
    $writer = new DirectSseWriter($socket, $loop, true, 65536);
    $connection = new Connection($writer, 65536);
    $received = '';

    try {
        expect($writer->bufferedBytes())->toBe(0);
        if ($pending) {
            $writer->deferFinalWrite();
            $connection->send('first');
            expect($writer->bufferedBytes())->toBe(strlen("5\r\nfirst\r\n"));
        }

        $connection->end('last');
        $expected = ($pending ? "5\r\nfirst\r\n" : '')."4\r\nlast\r\n0\r\n\r\n";
        expect(fread($peer, 65536))->toBe('')
            ->and($writer->bufferedBytes())->toBe(strlen($expected))
            ->and($connection->isClosed())->toBeTrue();

        $loop->addReadStream($peer, function ($peer) use ($loop, &$received): void {
            $received .= fread($peer, 65536);
            if (feof($peer)) {
                $loop->stop();
            }
        });
        $loop->addTimer(2, $loop->stop(...));
        $loop->run();

        expect($received)->toBe($expected)->and($writer->bufferedBytes())->toBe(0);
    } finally {
        $loop->removeReadStream($peer);
        $socket->close();
        fclose($peer);
    }
})->with(['empty queue' => false, 'queued frame' => true]);

it('distinguishes unwritable sockets from a temporary zero-byte write', function (bool $remoteEof) {
    [$resource, $peer] = directSsePair();
    $loop = new StreamSelectLoop;
    $socket = new TcpConnection($resource, $loop);
    $writer = new DirectSseWriter($socket, $loop, false, 4096);
    $unwritten = new ReflectionMethod($writer, 'handleUnwritten');

    try {
        expect($unwritten->invoke($writer, 0, false))->toBe(0)
            ->and($writer->isWritable())->toBeTrue();

        if ($remoteEof) {
            expect(stream_socket_shutdown($peer, STREAM_SHUT_WR))->toBeTrue();
            stream_set_blocking($resource, true);
            stream_set_timeout($resource, 1);
            expect(fread($resource, 1))->toBe('')->and(feof($resource))->toBeTrue();
            stream_set_blocking($resource, false);
        }

        expect($unwritten->invoke($writer, $remoteEof ? 0 : false, false))->toBeNull()
            ->and($writer->isWritable())->toBeFalse();
    } finally {
        $socket->close();
        fclose($peer);
    }
})->with(['EOF' => true, 'failed write' => false]);
