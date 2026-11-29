<?php

use Arttecs\Murmur\Exceptions\InvalidToken;
use Arttecs\Murmur\Server\Auth\Signature;
use Arttecs\Murmur\Server\Auth\TokenIssuer;
use Arttecs\Murmur\Server\Auth\TokenVerifier;
use Firebase\JWT\JWT;

it('round-trips a grant', function () {
    $jwt = (new TokenIssuer('s3cret-s3cret-s3cret-s3cret-s3cret', fn () => 1000))->issue(['private-a', 'private-b'], 900);
    $grant = (new TokenVerifier('s3cret-s3cret-s3cret-s3cret-s3cret', fn () => 1001))->verify($jwt);
    expect($grant->topics)->toBe(['private-a', 'private-b']);
    expect($grant->expiresAt)->toBe(1900);
    expect($grant->allows('private-a'))->toBeTrue();
    expect($grant->allows('private-c'))->toBeFalse();
});

it('rejects an expired token', function () {
    $jwt = (new TokenIssuer('s3cret-s3cret-s3cret-s3cret-s3cret', fn () => 1000))->issue(['private-a'], 900);
    (new TokenVerifier('s3cret-s3cret-s3cret-s3cret-s3cret', fn () => 1901))->verify($jwt);
})->throws(InvalidToken::class);

it('rejects a token signed with another secret', function () {
    $jwt = (new TokenIssuer('other-other-other-other-other-other', fn () => 1000))->issue(['private-a'], 900);
    (new TokenVerifier('s3cret-s3cret-s3cret-s3cret-s3cret', fn () => 1001))->verify($jwt);
})->throws(InvalidToken::class);

it('rejects garbage', function () {
    (new TokenVerifier('s3cret-s3cret-s3cret-s3cret-s3cret'))->verify('not-a-jwt');
})->throws(InvalidToken::class);

it('rejects secrets shorter than 32 bytes', function () {
    expect(fn () => new TokenIssuer('short'))->toThrow(InvalidArgumentException::class, 'at least 32 bytes');
    expect(fn () => new TokenVerifier('short'))->toThrow(InvalidArgumentException::class, 'at least 32 bytes');
    expect(fn () => Signature::sign('short', 1000, '{}'))->toThrow(InvalidArgumentException::class, 'at least 32 bytes');
});

it('rejects a token signed with another algorithm', function () {
    $jwt = JWT::encode(['topics' => ['private-a'], 'exp' => 1900], str_repeat('k', 64), 'HS512');
    (new TokenVerifier(str_repeat('k', 64), fn () => 1000))->verify($jwt);
})->throws(InvalidToken::class);

it('rejects a token without a valid list of topics', function (array $claims) {
    $jwt = JWT::encode($claims + ['exp' => 1900], 's3cret-s3cret-s3cret-s3cret-s3cret', 'HS256');
    (new TokenVerifier('s3cret-s3cret-s3cret-s3cret-s3cret', fn () => 1000))->verify($jwt);
})->with([
    'missing' => [[]],
    'map' => [['topics' => ['a' => 'x']]],
    'non-string' => [['topics' => [1]]],
])->throws(InvalidToken::class);

it('rejects a token without an expiration', function () {
    $jwt = JWT::encode(['topics' => ['private-a']], 's3cret-s3cret-s3cret-s3cret-s3cret', 'HS256');
    (new TokenVerifier('s3cret-s3cret-s3cret-s3cret-s3cret', fn () => 1000))->verify($jwt);
})->throws(InvalidToken::class);

it('ignores and restores the global jwt clock and leeway', function () {
    JWT::$timestamp = 5;
    JWT::$leeway = 3600;

    try {
        $jwt = (new TokenIssuer('s3cret-s3cret-s3cret-s3cret-s3cret', fn () => 1000))->issue(['private-a'], 900);
        $verifier = new TokenVerifier('s3cret-s3cret-s3cret-s3cret-s3cret', fn () => 1901);

        expect(fn () => $verifier->verify($jwt))->toThrow(InvalidToken::class);
        expect(JWT::$timestamp)->toBe(5);
        expect(JWT::$leeway)->toBe(3600);
    } finally {
        JWT::$timestamp = null;
        JWT::$leeway = 0;
    }
});

it('accepts a fresh token when the issuer clock is thirty seconds ahead', function () {
    $secret = 's3cret-s3cret-s3cret-s3cret-s3cret';
    $jwt = (new TokenIssuer($secret, fn () => 1030))->issue(['private-a'], 900);
    $grant = (new TokenVerifier($secret, fn () => 1000))->verify($jwt);

    expect($grant->topics)->toBe(['private-a']);
    expect($grant->expiresAt)->toBe(1930);
    expect(fn () => (new TokenVerifier($secret, fn () => 1930))->verify($jwt))->toThrow(InvalidToken::class);
});

it('round-trips a signed presence member', function () {
    $secret = str_repeat('k', 64);
    $token = (new TokenIssuer($secret))->issue(['presence-room'], 60, ['id' => '42', 'info' => ['name' => 'Ada']]);
    $member = (new TokenVerifier($secret))->verify($token)->member;

    expect($member->id)->toBe('42')->and($member->info->name)->toBe('Ada');
});

it('keeps the member optional', function () {
    $secret = str_repeat('k', 64);
    $token = (new TokenIssuer($secret))->issue(['private-room'], 60);

    expect((new TokenVerifier($secret))->verify($token)->member)->toBeNull();
});

it('rejects invalid signed member claims', function (mixed $member) {
    $secret = str_repeat('k', 64);
    $token = JWT::encode(['topics' => ['presence-room'], 'exp' => time() + 60, 'member' => $member], $secret, 'HS256');

    expect(fn () => (new TokenVerifier($secret))->verify($token))->toThrow(InvalidToken::class);
})->with([
    'null' => [null],
    'list' => [[]],
    'numeric id' => [['id' => 42]],
    'empty id' => [['id' => '']],
    'control character' => [['id' => "x\n"]],
    'long id' => [['id' => str_repeat('a', 129)]],
    'large info' => [['id' => '42', 'info' => str_repeat('a', 2048)]],
]);

it('refuses to issue an oversized member claim', function () {
    $issuer = new TokenIssuer(str_repeat('k', 64));

    expect(fn () => $issuer->issue(['presence-room'], 60, ['id' => '42', 'info' => str_repeat('a', 2048)]))
        ->toThrow(InvalidArgumentException::class);
});

it('rejects excessive nesting in presence member information', function () {
    $info = 'leaf';
    for ($i = 0; $i < 40; $i++) {
        $info = [$info];
    }
    $issue = new TokenIssuer(str_repeat('k', 64));
    expect(fn () => $issue->issue(['presence-room'], 60, ['id' => 'member', 'info' => $info]))
        ->toThrow(InvalidArgumentException::class);
});

it('rejects an externally signed presence claim over the depth limit', function () {
    $secret = str_repeat('k', 64);
    $info = json_decode(str_repeat('[', 40).'"leaf"'.str_repeat(']', 40), flags: JSON_THROW_ON_ERROR);
    $token = JWT::encode([
        'topics' => ['presence-room'], 'exp' => time() + 60,
        'member' => ['id' => 'member', 'info' => $info],
    ], $secret, 'HS256');
    expect(fn () => (new TokenVerifier($secret))->verify($token))->toThrow(InvalidToken::class);
});
