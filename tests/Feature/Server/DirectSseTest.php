<?php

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
