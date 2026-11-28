<?php

use Arttecs\Murmur\Server\Auth\ControlCredential;
use Arttecs\Murmur\Server\Auth\Grant;
use Arttecs\Murmur\Server\Http\HeldConnection;
use Arttecs\Murmur\Server\Hub;
use Arttecs\Murmur\Server\ServerConfig;
use Arttecs\Murmur\Server\SubscriptionRegistry;
use React\EventLoop\StreamSelectLoop;
use React\Stream\ThroughStream;

it('applies only newer revisions to attached streams and retains unexpired grants', function () {
    $config = new ServerConfig(str_repeat('x', 32));
    $hub = new Hub;
    $registry = new SubscriptionRegistry($config, $hub, new StreamSelectLoop);
    $connection = new HeldConnection(new ThroughStream, 4096, null);
    $hub->attach($connection, ['news']);
    $control = $registry->register($connection, ['news'], [], fn () => null);
    $handle = ControlCredential::verify($config->secret, $control)['handle'];
    $now = time();

    expect($registry->apply($handle, 1, ['news'], [], $now)->body)->toBe(['error' => 'not_attached']);
    $connection->release();
    expect($registry->apply($handle, 1, ['private-a'], [], $now)->status)->toBe(422);

    $first = new Grant(['private-a'], $now + 10);
    $second = new Grant(['private-b'], $now + 20);
    expect($registry->apply($handle, 1, ['private-a'], [$first], $now)->body['expires_at'])->toBe($first->expiresAt)
        ->and($registry->apply($handle, 1, ['news'], [], $now)->body)->toBe([
            'error' => 'stale_revision', 'rev' => 1, 'topics' => ['private-a'],
        ])
        ->and($registry->apply($handle, 2, ['private-a', 'private-b'], [$second], $now)->body['topics'])->toBe(['private-a', 'private-b'])
        ->and($registry->apply($handle, 3, ['private-a', 'private-b'], [], $first->expiresAt)->body)->toBe([
            'rev' => 3, 'topics' => ['private-b'], 'denied' => ['private-a'], 'expires_at' => $second->expiresAt, 'position' => null,
        ]);

    $connection->close();
    expect($registry->apply($handle, 4, ['news'], [], $now)->status)->toBe(404);
});
