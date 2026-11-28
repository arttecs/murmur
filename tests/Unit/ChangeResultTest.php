<?php

use Arttecs\Murmur\Server\ChangeResult;

it('rejects an unsupported relay status or malformed body', function (int $status, ?array $body) {
    expect(ChangeResult::fromArray(['status' => $status, 'body' => $body]))->toBeNull();
})->with([
    'unsupported status' => [201, null],
    'missing success fields' => [200, ['rev' => 1]],
    'invalid revision' => [200, ['rev' => '1', 'topics' => [], 'denied' => [], 'expires_at' => null, 'position' => null]],
    'invalid topics' => [200, ['rev' => 1, 'topics' => ['bad topic'], 'denied' => [], 'expires_at' => null, 'position' => null]],
    'invalid denied list' => [200, ['rev' => 1, 'topics' => [], 'denied' => ['a' => 'news'], 'expires_at' => null, 'position' => null]],
    'invalid expiry' => [200, ['rev' => 1, 'topics' => [], 'denied' => [], 'expires_at' => 1.5, 'position' => null]],
    'invalid position' => [200, ['rev' => 1, 'topics' => [], 'denied' => [], 'expires_at' => null, 'position' => 'bad']],
    'unknown conflict' => [409, ['error' => 'other']],
    'incomplete stale revision' => [409, ['error' => 'stale_revision']],
    'unknown not found error' => [404, ['error' => 'other']],
    'unknown token error' => [422, ['error' => 'other']],
    'unavailable with body' => [503, ['error' => 'other']],
]);

it('clamps the relay retry delay', function (int $delay, int $expected) {
    expect(ChangeResult::fromArray(['status' => 429, 'retryAfter' => $delay])?->retryAfter)->toBe($expected);
})->with([[0, 1], [120, 60]]);

it('drops unrecognized fields from a relay response', function () {
    $body = ['error' => 'stale_revision', 'rev' => 2, 'topics' => ['news']];
    expect(ChangeResult::fromArray(['status' => 409, 'body' => $body + ['extra' => true], 'extra' => true])?->toArray())
        ->toBe(['status' => 409, 'body' => $body, 'retryAfter' => null]);
});
