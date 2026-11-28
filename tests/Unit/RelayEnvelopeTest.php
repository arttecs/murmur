<?php

use Arttecs\Murmur\Server\Relay\RelayEnvelope;

it('authenticates requests and replies across reordered object keys', function () {
    $envelope = new RelayEnvelope('shared secret');
    $node = str_repeat('b', 16);
    $request = $envelope->request(str_repeat('a', 16), $node, ['topics' => ['news'], 'rev' => 1]);
    expect($envelope->verifyRequest($node, array_reverse($request)))->toBe(['rev' => 1, 'topics' => ['news']]);

    $reply = $envelope->reply($request, ['status' => 404]);
    expect($envelope->verifyReply($request, $reply))->toBe(['status' => 404])
        ->and($envelope->verifyReply($request, ['status' => 200] + $reply))->toBeNull()
        ->and($envelope->verifyReply($request, ['mac' => $request['mac']]))->toBeNull()
        ->and((new RelayEnvelope('wrong secret'))->verifyReply($request, $reply))->toBeNull();
});

it('rejects a tampered relay request', function (string $field, mixed $value) {
    $envelope = new RelayEnvelope('shared secret');
    $node = str_repeat('b', 16);
    $request = $envelope->request(str_repeat('a', 16), $node, ['rev' => 1]);

    expect(fn () => $envelope->verifyRequest($node, [$field => $value] + $request))->toThrow(InvalidArgumentException::class);
})->with([
    ['from', 'cccccccccccccccc'],
    ['to', 'cccccccccccccccc'],
    ['nonce', 'cccccccccccccccccccccccccccccccc'],
    ['mac', 'invalid'],
    ['rev', 2],
]);
