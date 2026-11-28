<?php

use Arttecs\Murmur\Server\RateLimiter;

it('limits bursts, refills, and evicts the least recent key', function () {
    $limiter = new RateLimiter(120, 2);

    for ($i = 0; $i < 120; $i++) {
        expect($limiter->attempt('a', 0))->toBeNull();
    }

    expect($limiter->attempt('a', 0))->toBe(1)
        ->and($limiter->attempt('a', 0.5))->toBeNull()
        ->and($limiter->attempt('b', 0.5))->toBeNull()
        ->and($limiter->attempt('c', 0.5))->toBeNull()
        ->and($limiter->attempt('a', 0.5))->toBeNull();

    $short = new RateLimiter(1);
    expect($short->attempt('a', 0))->toBeNull()
        ->and($short->attempt('a', 0))->toBe(60);
    $short->forget('a');
    expect($short->attempt('a', 0))->toBeNull();
});

it('refills after a backwards clock jump with a bounded delay', function () {
    $limiter = new RateLimiter(1);

    expect($limiter->attempt('a', 10000))->toBeNull()
        ->and($limiter->attempt('a', 0))->toBe(60)
        ->and($limiter->attempt('a', 60))->toBeNull();
});
