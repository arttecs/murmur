<?php

use Arttecs\Murmur\Server\Presence\RedisPresenceKeys;

it('derives a prefix in the stream slot', function (string $stream, string $prefix) {
    expect(RedisPresenceKeys::prefix($stream))->toBe($prefix);
})->with([
    ['murmur:events', '{murmur:events}:presence:'],
    ['app:{murmur}:events', '{murmur}:presence:'],
    ['x{a}{b}', '{a}:presence:'],
    ['app_murmur:events', '{app_murmur:events}:presence:'],
]);

it('rejects an unusable stream hash tag', function (string $stream) {
    expect(fn () => RedisPresenceKeys::prefix($stream))
        ->toThrow(InvalidArgumentException::class, 'murmur.redis.stream');
})->with(['murmur:{}:events', 'a}b', '{a', '{}{x}']);

it('isolates different streams that share a cluster slot', function () {
    expect(RedisPresenceKeys::namespace('a:{shared}:events'))
        ->not->toBe(RedisPresenceKeys::namespace('b:{shared}:events'));
});
