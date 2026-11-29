<?php

use Arttecs\Murmur\Server\Log\RedisEventLog;
use Arttecs\Murmur\Server\Presence\RedisPresenceStore;
use Arttecs\Murmur\Tests\Support\ManualPresenceLoop;
use Clue\React\Redis\Client;
use Evenement\EventEmitter;
use React\EventLoop\Loop;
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

    $deadlineReached = false;
    $deadline = Loop::addTimer(0.1, function () use (&$deadlineReached): void {
        $deadlineReached = true;
    });
    try {
        expect(fn () => await($store->heartbeat()))->toThrow(TimeoutException::class);
        expect($deadlineReached)->toBeFalse();
        expect($hung->closed)->toBeTrue();
        expect(await($store->heartbeat()))->toBe('generation');
    } finally {
        Loop::cancelTimer($deadline);
        await($store->close());
    }
});

it('passes the Redis log query timeout to its presence store', function () {
    $log = new RedisEventLog('redis://localhost', 'events', queryTimeoutSeconds: 0.031);
    $store = $log->presenceStore('node', 10, 2048);
    try {
        expect((new ReflectionProperty($store, 'queryTimeout'))->getValue($store))->toBe(0.031);
    } finally {
        await($store->close());
        $log->close();
    }
});

it('clamps heartbeat deadlines while retaining the join and leave query timeout', function () {
    $loop = new ManualPresenceLoop(Loop::get());
    $factory = fn () => new class extends EventEmitter implements Client
    {
        public function __call($name, $args)
        {
            return (new Deferred)->promise();
        }

        public function end() {}

        public function close() {}
    };
    $store = new RedisPresenceStore('redis://localhost', 'events', 'node', 100, 10, loop: $loop, queryTimeout: 20, connect: $factory);
    try {
        foreach ([
            4.0 => fn () => $store->heartbeat(),
            20.0 => fn () => $store->leave('presence-room', 'node.a'),
        ] as $seconds => $request) {
            $pending = $request();
            expect($loop->nextDelay())->toBe((float) $seconds);
            $loop->fire();
            expect(fn () => await($pending))->toThrow(TimeoutException::class);
        }
    } finally {
        await($store->close());
    }
});
