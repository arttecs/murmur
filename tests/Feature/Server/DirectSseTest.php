<?php

use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\LifecycleRecorder;
use Arttecs\Murmur\Server\Sse\Frame;
use Arttecs\Murmur\Tests\Support\ServerHarness;
use React\Promise\Deferred;

use function React\Async\await;
use function React\Promise\Timer\timeout;

it('preserves the SSE wire response and clears the request deadline', function (string $version, bool $post, bool $expectContinue) {
    $h = ServerHarness::start(['liveSubscriptions' => false, 'presence' => false, 'retryMs' => 1000]);
    $client = $h->connect();
    $id = str_repeat('a', 32);
    $wire = '';
    $received = new Deferred;
    $closing = new Deferred;

    $client->on('data', function (string $bytes) use (&$wire, $received): void {
        $wire .= $bytes;
        if (str_contains($wire, 'event: murmur.attached') && str_contains($wire, "data: {}\n\n")) {
            $received->resolve(null);
        }
    });
    $client->on('close', fn () => $closing->resolve(null));

    try {
        if ($post) {
            $body = json_encode(['topics' => ['news'], 'connection' => $id], JSON_THROW_ON_ERROR);
            $expect = $expectContinue ? "Expect: 100-continue\r\n" : '';
            $client->write("POST /sse HTTP/{$version}\r\nHost: localhost\r\nContent-Length: ".strlen($body)."\r\n".$expect."\r\n".$body);
        } else {
            $client->write("GET /sse?topics=news&connection={$id} HTTP/{$version}\r\nHost: localhost\r\n\r\n");
        }

        await(timeout($received->promise(), 2.0));
        expect($h->trackedSocketCount())->toBe(1)->and($h->trackedRequestDeadlineCount())->toBe(0);

        $head = "HTTP/{$version} 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nX-Accel-Buffering: no\r\nConnection: close\r\nX-Murmur-Protocol: 1\r\nVary: Origin\r\nServer: ReactPHP/1\r\nDate: DATE\r\n";
        if ($version === '1.1') {
            $head .= "Transfer-Encoding: chunked\r\n";
        }
        if ($expectContinue) {
            $head = "HTTP/1.1 100 Continue\r\n\r\n".$head;
        }

        $encode = static fn (string $frame): string => $version === '1.1'
            ? dechex(strlen($frame))."\r\n".$frame."\r\n"
            : $frame;
        $expected = $head."\r\n".$encode(Frame::retry(1000)).$encode(Frame::connected($id, 20)).$encode(Frame::attached(null));
        expect(preg_replace('/^Date: [^\r\n]+/m', 'Date: DATE', $wire))->toBe($expected);

        await($h->shutdown(1));
        await(timeout($closing->promise(), 2.0));
        expect($wire)->toEndWith($version === '1.1' ? "0\r\n\r\n" : "\n\n")
            ->and($h->metrics()->value('murmur_errors_total'))->toBe(0)
            ->and($h->trackedSocketCount())->toBe(0);
    } finally {
        $client->close();
    }
})->with([
    'HTTP/1.0 GET' => ['1.0', false, false],
    'HTTP/1.1 GET' => ['1.1', false, false],
    'HTTP/1.1 POST' => ['1.1', true, false],
    'HTTP/1.1 POST with Expect' => ['1.1', true, true],
]);

/** Record lifecycle closes synchronously so shutdown ordering is observable. */
function directSseRecorder(): LifecycleRecorder
{
    return new class(100) extends LifecycleRecorder
    {
        public array $seen = [];

        public function enqueue(array $record): int
        {
            $this->seen[] = $record;

            return 0;
        }
    };
}

it('applies the socket queue limit only to direct subscriptions', function (bool $legacy) {
    $recorder = directSseRecorder();
    $h = ServerHarness::start(['maxBufferBytes' => 65536], lifecycle: $recorder);
    $client = $h->subscribeWithoutReading('/sse?topics=news', legacy: $legacy);

    try {
        expect((string) $h->pollHealth(1)->getBody())->toBe('{"status":"ok","connections":1}');
        $h->log->append(new Event('news', 'large', str_repeat('x', 131072)));
        expect($h->metrics()->value('murmur_slow_consumers_total'))->toBe($legacy ? 1 : 0)
            ->and($h->trackedSocketCount())->toBe($legacy ? 0 : 1);

        $event = new Event('news', 'more', str_repeat('x', 60000));
        for ($attempt = 0; $attempt < 1000 && $h->trackedSocketCount() > 0; $attempt++) {
            $h->log->append($event);
        }

        expect($h->metrics()->value('murmur_slow_consumers_total'))->toBe(1)
            ->and($h->metrics()->value('murmur_errors_total'))->toBe(0)
            ->and($h->trackedSocketCount())->toBe(0)
            ->and(array_column($recorder->seen, 'reason'))->toBe(['slow_consumer']);
    } finally {
        $client->close();
    }
})->with(['direct' => false, 'fallback' => true]);

it('records a peer reset during dispatch as a client close', function (bool $legacy) {
    if (! function_exists('socket_import_stream')) {
        $this->markTestSkipped('TCP reset requires ext-sockets.');
    }

    $recorder = directSseRecorder();
    $h = ServerHarness::start(lifecycle: $recorder);
    $client = $h->subscribeWithoutReading('/sse?topics=news', legacy: $legacy);

    try {
        expect((string) $h->pollHealth(1)->getBody())->toBe('{"status":"ok","connections":1}');
        socket_set_option(socket_import_stream($client->stream), SOL_SOCKET, SO_LINGER, ['l_onoff' => 1, 'l_linger' => 0]);
        fclose($client->stream);

        for ($index = 0; $index < 3; $index++) {
            $h->log->append(new Event('news', 'tick', $index));
        }

        expect((string) $h->pollHealth(0)->getBody())->toBe('{"status":"ok","connections":0}')
            ->and(array_column($recorder->seen, 'reason'))->toBe(['client'])
            ->and($h->metrics()->value('murmur_errors_total'))->toBe(0);
    } finally {
        $client->close();
    }
})->with(['direct' => false, 'fallback' => true]);

it('records both stream closes before the last socket completes shutdown', function (bool $legacy) {
    $recorder = directSseRecorder();
    $h = ServerHarness::start([
        'maxBufferBytes' => 65536, 'shutdownGraceSeconds' => 20.0, 'shutdownSpreadSeconds' => 10.0,
    ], lifecycle: $recorder);
    $first = $h->connect();
    $attached = new Deferred;
    $firstClosed = new Deferred;
    $wire = '';

    $first->on('data', function (string $data) use (&$wire, $attached): void {
        $wire .= $data;
        if (str_contains($wire, 'murmur.attached')) {
            $attached->resolve(null);
        }
    });
    $first->on('close', fn () => $firstClosed->resolve(null));
    $expect = $legacy ? "Expect: test-fallback\r\n" : '';
    $first->write("GET /sse?topics=other HTTP/1.1\r\nHost: localhost\r\n{$expect}\r\n");
    await(timeout($attached->promise(), 2.0));

    $stalled = $h->subscribeWithoutReading('/sse?topics=news', legacy: $legacy);
    try {
        expect((string) $h->pollHealth(2)->getBody())->toBe('{"status":"ok","connections":2}');
        $shutdown = $h->shutdown()->then(fn () => array_column($recorder->seen, 'reason'));
        await(timeout($firstClosed->promise(), 2.0));
        expect($h->trackedSocketCount())->toBe(1);

        $event = new Event('news', 'large', str_repeat('x', 131072));
        for ($attempt = 0; $attempt < 1000 && $h->trackedSocketCount() > 0; $attempt++) {
            $h->log->append($event);
        }

        expect(await(timeout($shutdown, 2.0)))->toBe(['shutdown', 'slow_consumer']);
    } finally {
        $first->close();
        $stalled->close();
    }
})->with(['direct' => false, 'fallback' => true]);
