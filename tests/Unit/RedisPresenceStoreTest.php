<?php

use Arttecs\Murmur\Server\Presence\RedisPresenceStore;
use Clue\React\Redis\Client;
use Evenement\EventEmitter;
use React\Promise\Deferred;
use React\Promise\Timer\TimeoutException;

use function React\Async\await;
use function React\Promise\resolve;

it('replaces a timed-out Redis presence connection before its next command', function () {
    $factory = function (bool $hung): Client {
        return new class($hung) extends EventEmitter implements Client
        {
            public bool $closed = false;

            public function __construct(private bool $hung) {}

            public function __call($name, $args)
            {
                return $this->hung ? (new Deferred)->promise() : resolve('generation');
            }

            public function end()
            {
                $this->close();
            }

            public function close()
            {
                $this->closed = true;
            }
        };
    };
    $hung = $factory(true);
    $fresh = $factory(false);
    $store = new RedisPresenceStore('redis://localhost', 'events', 'node', 100, 100, queryTimeout: 0.01, connect: function () use ($hung, $fresh) {
        return $hung->closed ? $fresh : $hung;
    });

    try {
        expect(fn () => await($store->heartbeat()))->toThrow(TimeoutException::class);
        expect($hung->closed)->toBeTrue();
        expect(await($store->heartbeat()))->toBe('generation');
    } finally {
        await($store->close());
    }
});
