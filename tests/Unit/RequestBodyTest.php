<?php

use Arttecs\Murmur\Server\Http\RequestBody;
use Psr\Http\Message\StreamInterface;
use React\Http\Io\HttpBodyStream;
use React\Http\Message\ServerRequest;
use React\Stream\ThroughStream;

it('rejects an oversized non-streaming body with unknown size', function () {
    $body = $this->createStub(StreamInterface::class);
    $body->method('getSize')->willReturn(null);
    $body->method('__toString')->willReturn('too long');
    $request = (new ServerRequest('POST', '/sse'))->withBody($body);

    expect(RequestBody::read($request, 4))->toBeFalse();
});

it('settles a cancelled partial body and releases its listeners', function () {
    $input = new ThroughStream;
    $body = new HttpBodyStream($input, null);
    $request = (new ServerRequest('POST', '/sse'))->withBody($body);
    $called = false;
    $settled = false;
    $result = RequestBody::then($request, 20, function () use (&$called): void {
        $called = true;
    });
    $result->then(null, function () use (&$settled): void {
        $settled = true;
    });

    $input->write('{');
    $result->cancel();

    expect($called)->toBeFalse()
        ->and($settled)->toBeTrue()
        ->and($body->isReadable())->toBeFalse()
        ->and($body->listeners())->toBe([]);
});
