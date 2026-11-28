<?php

use Arttecs\Murmur\Server\Auth\Member;
use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\Log\MemoryEventLog;
use Arttecs\Murmur\Server\Presence\MemoryPresenceStore;
use Arttecs\Murmur\Server\Presence\PresenceFailure;
use Arttecs\Murmur\Server\Presence\RedisPresenceKeys;
use Arttecs\Murmur\Server\Presence\RedisPresenceStore;
use Clue\React\Redis\Factory;
use Clue\Redis\Protocol\Model\ErrorReply;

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
        expect(await($old->heartbeat()))->toBeFalse();
        await($old->join('presence-room', 'old.a', new Member('a', 'original')));
        $before = await($old->join('presence-room', 'old.b', new Member('b')));
        await($redis->zadd($prefix.'nodes', 0, 'old'));
        $reconnect = await($new->join('presence-room', 'new.a', new Member('a', 'reconnected')));
        expect($reconnect)->toEqual($before);

        await(React\Promise\all([$new->reap(), $reaper->reap()]));
        $after = await($new->join('presence-room', 'new.a', new Member('a')));
        expect(array_column($after->members, 'id'))->toBe(['a']);
        expect($after->members[0]->info)->toBe('original');
        expect(await($old->heartbeat()))->toBeFalse();
        expect(await($old->heartbeat()))->toBeTrue();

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
        await($redis->hset($prefix.'epochs', 'node', 1));
        expect(fn () => await($store->join('presence-room', 'node.entry', new Member('stale'))))
            ->toThrow(ErrorReply::class, 'stale presence operation');
        expect(await($redis->xlen($stream)))->toBe(0);

        $snapshot = await($store->join('presence-room', 'node.entry', new Member('retried')));
        expect(array_column($snapshot->members, 'id'))->toBe(['retried']);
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
