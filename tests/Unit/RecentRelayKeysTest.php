<?php

use Arttecs\Murmur\Server\Relay\RecentKeys;

it('bounds the relay cache and evicts the least recently used key', function () {
    $keys = new RecentKeys(3);
    $keys->remember('hot');
    $keys->remember('cold');
    $keys->remember('expiring', 5);
    expect($keys->has('hot', 1))->toBeTrue();

    $keys->remember('new');
    expect($keys->has('cold', 2))->toBeFalse()
        ->and($keys->has('hot', 2))->toBeTrue()
        ->and($keys->has('expiring', 4))->toBeTrue()
        ->and($keys->has('expiring', 5))->toBeFalse();

    for ($i = 0; $i < 10000; $i++) {
        $keys->remember('key-'.$i);
    }

    expect($keys->has('hot', 6))->toBeFalse()
        ->and($keys->has('key-9996', 6))->toBeFalse()
        ->and($keys->has('key-9997', 6))->toBeTrue();
});
