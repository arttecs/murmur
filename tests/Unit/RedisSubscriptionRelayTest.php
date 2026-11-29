<?php

use Arttecs\Murmur\Server\Relay\RedisSubscriptionRelay;
use React\EventLoop\StreamSelectLoop;
use React\Promise\Deferred;

it('settles a reply only from the addressed node', function () {
    $loop = new StreamSelectLoop;
    $relay = new RedisSubscriptionRelay('redis://127.0.0.1:6379', loop: $loop);
    $pending = new ReflectionProperty($relay, 'pending');
    $receive = new ReflectionMethod($relay, 'receive');
    $id = str_repeat('c', 32);
    $owner = str_repeat('a', 16);
    $deferred = new Deferred;
    $replies = [];
    $deferred->promise()->then(function ($reply) use (&$replies): void {
        $replies[] = $reply;
    });
    $pending->setValue($relay, [$id => [$owner, $deferred, $loop->addTimer(1, fn () => null), false]]);
    $reply = ['type' => 'reply', 'id' => $id, 'payload' => ['status' => 503]];

    try {
        $receive->invoke($relay, json_encode($reply + ['from' => str_repeat('b', 16)], JSON_THROW_ON_ERROR));
        expect($replies)->toBe([]);
        $receive->invoke($relay, json_encode($reply + ['from' => $owner], JSON_THROW_ON_ERROR));
        expect($replies)->toBe([['status' => 503]]);
    } finally {
        $relay->close();
    }
});
