<?php

use Arttecs\Murmur\Server\ConnectionId;

it('parses socket IDs while keeping connection IDs unsuffixed', function () {
    $id = str_repeat('a', 32);
    $tab = '0123456789abcdef';

    expect(ConnectionId::parseSocketId($id))->toBe([$id, null])
        ->and(ConnectionId::parseSocketId("$id.$tab"))->toBe([$id, $tab])
        ->and(ConnectionId::isValid("$id.$tab"))->toBeFalse();
});

it('rejects malformed socket IDs', function (string $socket) {
    expect(ConnectionId::parseSocketId($socket))->toBeNull();
})->with([
    'short tab' => str_repeat('a', 32).'.0123456789abcde',
    'long tab' => str_repeat('a', 32).'.0123456789abcdef0',
    'uppercase tab' => str_repeat('a', 32).'.0123456789abcdeF',
    'invalid tab character' => str_repeat('a', 32).'.0123456789abcdeg',
    'empty tab' => str_repeat('a', 32).'.',
    'multiple dots' => str_repeat('a', 32).'..0123456789abcdef',
    'invalid base' => 'bad.0123456789abcdef',
    'empty socket' => '',
]);
