<?php

use Arttecs\Murmur\Server\Auth\Member;
use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\Log\MemoryEventLog;
use Arttecs\Murmur\Server\Presence\MemoryPresenceStore;
use Arttecs\Murmur\Server\Presence\PresenceFailure;
use Arttecs\Murmur\Server\Presence\RedisPresenceKeys;
use Arttecs\Murmur\Server\Presence\RedisPresenceStore;
use Clue\React\Redis\Client;
use Clue\React\Redis\Factory;
use Clue\Redis\Protocol\Model\ErrorReply;
use Evenement\EventEmitter;

use function React\Async\await;

it('keeps the first member info until the last entry leaves', function (string $driver) {
    $log = new MemoryEventLog;
    $events = [];
    $log->subscribe(function ($event) use (&$events): void {
        $events[] = $event;
    });
    $redis = null;
    $stream = 'murmur:test:'.bin2hex(random_bytes(16));
    if ($driver === 'redis') {
        $url = getenv('MURMUR_TEST_REDIS_URL') ?: 'redis://127.0.0.1:6379';
        $redis = (new Factory)->createLazyClient($url);
        try {
            await($redis->ping());
        } catch (Throwable $error) {
            if (getenv('CI') !== false) {
                throw $error;
            }

            $this->markTestSkipped('Redis is unreachable.');
        }
        $store = new RedisPresenceStore($url, $stream, 'n', 100, 1);
        $other = new RedisPresenceStore($url, $stream, 'm', 100, 1);
    } else {
        $store = $other = new MemoryPresenceStore($log, 1);
    }

    try {
        $first = await($store->join('presence-room', 'n.a', new Member('42', 'Old')));
        $duplicate = await($other->join('presence-room', 'm.b', new Member('42', 'New')));
        await($store->leave('presence-room', 'n.a'));
        $refresh = await($other->join('presence-room', 'm.b', new Member('42', 'New')));
        $full = await($other->join('presence-room', 'm.c', new Member('43')));
        await($other->leave('presence-room', 'm.b'));
        $rejoin = await($other->join('presence-room', 'm.b', new Member('42', 'New')));

        expect($duplicate->position)->toEqual($first->position)
            ->and($refresh)->toEqual($first)
            ->and($full)->toBe(PresenceFailure::Full)
            ->and($rejoin->members[0]->info)->toBe('New');
        if ($redis !== null) {
            $entries = await($redis->xrange($stream, '-', '+'));
            $events = array_map(function (array $entry): object {
                [$id, $values] = $entry;

                return (object) ['id' => EventId::tryParse($id), 'name' => $values[3]];
            }, $entries);
        }
        expect(array_column($events, 'name'))->toBe(['murmur.presence.joined', 'murmur.presence.left', 'murmur.presence.joined']);
        expect($first->position)->toEqual($events[0]->id)
            ->and($rejoin->position)->toEqual($events[2]->id);
    } finally {
        await($store->close());
        await($other->close());
        if ($redis !== null) {
            $keys = await($redis->keys(RedisPresenceKeys::namespace($stream).'*'));
            await($redis->del($stream, ...$keys));
            $redis->close();
        }
    }
})->with(['memory', 'redis']);

it('reaps dead entries exactly once and signals an unknown returning node', function () {
    $url = getenv('MURMUR_TEST_REDIS_URL') ?: 'redis://127.0.0.1:6379';
    $redis = (new Factory)->createLazyClient($url);
    try {
        await($redis->ping());
    } catch (Throwable $error) {
        if (getenv('CI') !== false) {
            throw $error;
        }

        $this->markTestSkipped('Redis is unreachable.');
    }

    $stream = 'murmur:test:'.bin2hex(random_bytes(16));
    $prefix = RedisPresenceKeys::namespace($stream);
    $old = new RedisPresenceStore($url, $stream, 'old', 100, 2);
    $new = new RedisPresenceStore($url, $stream, 'new', 100, 2);
    $reaper = new RedisPresenceStore($url, $stream, 'reaper', 100, 2);
    try {
        $generation = await($old->heartbeat());
        await($old->join('presence-room', 'old.a', new Member('a', 'original')));
        $before = await($old->join('presence-room', 'old.b', new Member('b')));
        await($redis->zadd($prefix.'nodes', 0, 'old'));
        $reconnect = await($new->join('presence-room', 'new.a', new Member('a', 'reconnected')));
        expect($reconnect)->toEqual($before);

        await(React\Promise\all([$new->reap(), $reaper->reap()]));
        $after = await($new->join('presence-room', 'new.a', new Member('a')));
        expect(array_column($after->members, 'id'))->toBe(['a']);
        expect($after->members[0]->info)->toBe('original');
        $newGeneration = await($old->heartbeat());
        expect($newGeneration)->not->toBe($generation);
        expect(await($old->heartbeat()))->toBe($newGeneration);

        $entries = await($redis->xrange($stream, '-', '+'));
        expect(array_map(fn (array $entry) => $entry[1][3], $entries))
            ->toBe(['murmur.presence.joined', 'murmur.presence.joined', 'murmur.presence.left']);
        expect(json_decode($entries[2][1][5], true))->toBe(['id' => 'b']);
        expect((string) $after->position)->toBe($entries[2][0]);
    } finally {
        await($old->close());
        await($new->close());
        await($reaper->close());
        $keys = await($redis->keys($prefix.'*'));
        await($redis->del($stream, ...$keys));
        $redis->close();
    }
});

it('uses the same Redis Cluster slot as the stream', function () {
    $url = getenv('MURMUR_TEST_REDIS_URL') ?: 'redis://127.0.0.1:6379';
    $redis = (new Factory)->createLazyClient($url);
    try {
        foreach (['murmur:events', 'app:{murmur}:events', 'x{a}{b}', 'app_murmur:events'] as $stream) {
            $slot = await(\React\Promise\Timer\timeout($redis->cluster('KEYSLOT', $stream), 2));
            $presenceSlot = await($redis->cluster('KEYSLOT', RedisPresenceKeys::namespace($stream).'nodes'));
            expect($presenceSlot)->toBe($slot);
        }
    } catch (Throwable $error) {
        if (! str_contains($error->getMessage(), 'cluster support disabled') && ! str_contains($error->getMessage(), 'unknown command') && getenv('CI') !== false) {
            throw $error;
        }

        $this->markTestSkipped('Redis Cluster KEYSLOT is unavailable.');
    } finally {
        $redis->close();
    }
});

it('rejects a delayed join from a superseded Redis write generation', function () {
    $url = getenv('MURMUR_TEST_REDIS_URL') ?: 'redis://127.0.0.1:6379';
    $redis = (new Factory)->createLazyClient($url);
    try {
        await($redis->ping());
    } catch (Throwable $error) {
        $redis->close();
        if (getenv('CI') !== false) {
            throw $error;
        }

        $this->markTestSkipped('Redis is unreachable.');
    }

    $stream = 'murmur:test:'.bin2hex(random_bytes(16));
    $prefix = RedisPresenceKeys::namespace($stream);
    $store = new RedisPresenceStore($url, $stream, 'node', 100, 10);

    try {
        await($redis->hset($prefix.'node:node', 'epoch', 1));
        expect(fn () => await($store->join('presence-room', 'node.entry', new Member('stale'))))
            ->toThrow(ErrorReply::class, 'stale presence operation');
        expect(await($redis->xlen($stream)))->toBe(0);

        $snapshot = await($store->join('presence-room', 'node.entry', new Member('retried')));
        expect(array_column($snapshot->members, 'id'))->toBe(['retried']);
        expect(await($redis->hget($prefix.'node:node', 'epoch')))->toBe('1');
    } finally {
        await($store->close());
        $keys = await($redis->keys($prefix.'*'));
        await($redis->del($stream, ...$keys));
        $redis->close();
    }
});

it('serializes concurrent joins and leaves of the same member across Redis nodes', function () {
    $url = getenv('MURMUR_TEST_REDIS_URL') ?: 'redis://127.0.0.1:6379';
    $redis = (new Factory)->createLazyClient($url);
    try {
        await($redis->ping());
    } catch (Throwable $error) {
        $redis->close();
        if (getenv('CI') !== false) {
            throw $error;
        }

        $this->markTestSkipped('Redis is unreachable.');
    }

    $stream = 'murmur:test:'.bin2hex(random_bytes(16));
    $left = new RedisPresenceStore($url, $stream, 'left', 100, 1);
    $right = new RedisPresenceStore($url, $stream, 'right', 100, 1);
    try {
        expect(await($redis->xlen($stream)))->toBe(0);
        [$first, $second] = await(\React\Promise\all([
            $left->join('presence-room', 'left.a', new Member('same', 'left')),
            $right->join('presence-room', 'right.b', new Member('same', 'right')),
        ]));
        expect($second)->toEqual($first);
        expect($first->position)->not->toBeNull();

        await(\React\Promise\all([
            $left->leave('presence-room', 'left.a'),
            $right->leave('presence-room', 'right.b'),
        ]));
        $entries = await($redis->xrange($stream, '-', '+'));
        expect($entries[0][0])->toBe((string) $first->position);
        expect(array_map(fn (array $entry) => $entry[1][3], $entries))
            ->toBe(['murmur.presence.joined', 'murmur.presence.left']);
    } finally {
        await($left->close());
        await($right->close());
        $keys = await($redis->keys(RedisPresenceKeys::namespace($stream).'*'));
        await($redis->del($stream, ...$keys));
        $redis->close();
    }
});

it('indexes a node topic until its final entry and reloads flushed scripts', function () {
    [$redis, $stream, $url] = redisStream();
    $prefix = RedisPresenceKeys::namespace($stream);
    $store = new RedisPresenceStore($url, $stream, 'node', 100, 10);
    $topic = 'presence-room';
    try {
        $a = new Member('a');
        await($store->join($topic, 'node.a', $a));
        await($store->join($topic, 'node.b', $a));
        await($redis->script('FLUSH'));
        await($store->leave($topic, 'node.a'));
        expect(await($redis->smembers($prefix.'n:node')))->toBe([$topic]);
        await($redis->del($stream));
        expect(await($store->join($topic, 'node.b', $a))->position)->toBeNull();
        await($store->leave($topic, 'node.b'));
        expect(await($redis->smembers($prefix.'n:node')))->toBe([]);
    } finally {
        await($store->close());
        $keys = await($redis->keys($prefix.'*'));
        await($redis->del($stream, ...$keys));
    }
});

it('bounds a reap pass, retains the fence, and detects a return after partial reaping', function () {
    [$redis, $stream, $url] = redisStream();
    $prefix = RedisPresenceKeys::namespace($stream);
    $old = new RedisPresenceStore($url, $stream, 'old', 200, 10);
    $reaper = new RedisPresenceStore($url, $stream, 'reaper', 200, 10);

    try {
        $before = await($old->heartbeat());
        for ($i = 1; $i <= 21; $i++) {
            await($old->join('presence-'.$i, 'old.entry', new Member('old')));
        }
        expect(await($redis->hget($prefix.'node:old', 'epoch')))->toBe('0');
        await($redis->zadd($prefix.'nodes', 0, 'old'));
        expect(await($reaper->reap()))->toBeTrue();
        expect(await($redis->scard($prefix.'n:old')))->toBe(1);
        $returned = await($old->heartbeat());
        expect($returned)->not->toBe($before);
        expect(await($reaper->reap()))->toBeFalse();
        expect(await($redis->scard($prefix.'n:old')))->toBe(1);

        await($redis->zadd($prefix.'nodes', 0, 'old'));
        expect(await($reaper->reap()))->toBeFalse();
        expect(await($redis->hget($prefix.'node:old', 'epoch')))->toBe('0');
        await($old->join('presence-1', 'old.entry', new Member('old')));
        $rejoined = await($old->heartbeat());
        expect($rejoined)->toBe((string) ((int) $returned + 1));
        expect(await($old->heartbeat()))->toBe($rejoined);
    } finally {
        await($old->close());
        await($reaper->close());
        $keys = await($redis->keys($prefix.'*'));
        await($redis->del($stream, ...$keys));
    }
});

it('rechecks the lease after obtaining a reap candidate', function () {
    [$redis, $stream, $url] = redisStream();
    $prefix = RedisPresenceKeys::namespace($stream);
    $old = new RedisPresenceStore($url, $stream, 'old', 100, 10);
    $client = new class((new Factory)->createLazyClient($url), $old) extends EventEmitter implements Client
    {
        public function __construct(private Client $client, private RedisPresenceStore $old) {}

        public function __call($command, $args)
        {
            return $command === 'srandmember'
                ? $this->old->heartbeat()->then(fn () => $this->client->{$command}(...$args))
                : $this->client->{$command}(...$args);
        }

        public function end()
        {
            $this->client->end();
        }

        public function close()
        {
            $this->client->close();
        }
    };
    $reaper = new RedisPresenceStore($url, $stream, 'reaper', 100, 10, connect: fn () => $client);
    try {
        await($old->join('presence-room', 'old.entry', new Member('retained')));
        await($redis->zadd($prefix.'nodes', 0, 'old'));
        expect(await($reaper->reap()))->toBeFalse();
        expect(await($redis->xlen($stream)))->toBe(1);
        expect(await($redis->smembers($prefix.'n:old')))->toBe(['presence-room']);
    } finally {
        await($old->close());
        await($reaper->close());
        $keys = await($redis->keys($prefix.'*'));
        await($redis->del($stream, ...$keys));
    }
});

it('reads stored members without applying the joining worker member byte limit', function () {
    [$redis, $stream, $url] = redisStream();
    $prefix = RedisPresenceKeys::namespace($stream);
    $large = new RedisPresenceStore($url, $stream, 'large', 100, 10, 2048);
    $small = new RedisPresenceStore($url, $stream, 'small', 100, 10, 64);
    $member = new Member('first', str_repeat('x', 512));
    try {
        await($large->join('presence-room', 'large.entry', $member));
        $snapshot = await($small->join('presence-room', 'small.entry', new Member('second')));
        expect($snapshot->members[0])->toEqual($member);
    } finally {
        await($large->close());
        await($small->close());
        $keys = await($redis->keys($prefix.'*'));
        await($redis->del($stream, ...$keys));
    }
});
