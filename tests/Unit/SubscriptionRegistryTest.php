<?php

use Arttecs\Murmur\Server\Auth\ControlCredential;
use Arttecs\Murmur\Server\Auth\Grant;
use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\Http\HeldConnection;
use Arttecs\Murmur\Server\Hub;
use Arttecs\Murmur\Server\ServerConfig;
use Arttecs\Murmur\Server\SubscriptionRegistry;
use React\EventLoop\LoopInterface;
use React\EventLoop\StreamSelectLoop;
use React\EventLoop\TimerInterface;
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

it('bounds retained coverage and protects subscribed topics from eviction', function () {
    $config = new ServerConfig(str_repeat('x', 32), maxTopicsPerConnection: 2);
    $registry = new SubscriptionRegistry($config, new Hub, new StreamSelectLoop);
    $connection = new HeldConnection(new ThroughStream, 4096, null);
    $connection->release();
    $now = time();
    $control = $registry->register($connection, ['private-active'], [new Grant(['private-active'], $now + 60)], fn () => null);
    $handle = ControlCredential::verify($config->secret, $control)['handle'];

    for ($rev = 1; $rev <= 30; $rev++) {
        expect($registry->apply($handle, $rev, ['private-active'], [new Grant(["private-other-$rev"], $now + 120 + $rev)], $now)->body['topics'])
            ->toBe(['private-active']);
    }

    $streams = (new ReflectionProperty($registry, 'streams'))->getValue($registry);
    expect($streams[$handle]['coverage'])->toHaveCount(4)
        ->and($registry->apply($handle, 31, ['private-active'], [new Grant(['private-active'], $now + 180)], $now)->body['expires_at'])->toBe($now + 180);
});

it('reports no expiry for grants beyond the timer horizon', function () {
    $config = new ServerConfig(str_repeat('x', 32));
    $registry = new SubscriptionRegistry($config, new Hub, new StreamSelectLoop);
    $connection = new HeldConnection(new ThroughStream, 4096, null);
    $connection->release();
    $control = $registry->register($connection, ['news'], [], fn () => null);
    $handle = ControlCredential::verify($config->secret, $control)['handle'];

    expect($registry->apply($handle, 1, ['private-news'], [new Grant(['private-news'], PHP_INT_MAX)], time())->body['expires_at'])->toBeNull();
});

it('returns not found when the attach heartbeat closes the stream', function () {
    $config = new ServerConfig(str_repeat('x', 32));
    $hub = new Hub;
    $registry = new SubscriptionRegistry($config, $hub, new StreamSelectLoop);
    $stream = new ThroughStream;
    $connection = new HeldConnection($stream, 1, null);
    $connection->release();
    $control = $registry->register($connection, ['news'], [], fn () => null);
    $handle = ControlCredential::verify($config->secret, $control)['handle'];
    $hub->dispatch(new Event('sports', 'update', id: new EventId(1, 0)));
    $stream->pause();

    expect($registry->apply($handle, 1, ['news'], [], time())->status)->toBe(404)
        ->and($connection->isClosed())->toBeTrue();
});

it('writes only a comment when the attach position is behind the stream cursor', function () {
    $config = new ServerConfig(str_repeat('x', 32));
    $hub = new Hub;
    $registry = new SubscriptionRegistry($config, $hub, new StreamSelectLoop);
    $stream = new ThroughStream;
    $frames = [];
    $stream->on('data', function ($frame) use (&$frames): void {
        $frames[] = $frame;
    });
    $connection = new HeldConnection($stream, 4096, null);
    $connection->release();
    $connection->sendEvent(new Event('news', 'replayed', id: new EventId(2, 0)));
    $hub->dispatch(new Event('sports', 'update', id: new EventId(1, 0)));
    $control = $registry->register($connection, ['news'], [], fn () => null);
    $handle = ControlCredential::verify($config->secret, $control)['handle'];

    $result = $registry->apply($handle, 1, ['news', 'sports'], [], time());

    expect($result->body['position'])->toBe('1-0')
        ->and($frames[1])->toStartWith("id: 2-0\n")
        ->and($frames[2])->toBe(": ping\n\n")
        ->and($frames)->toHaveCount(3);
});

it('cancels and replaces the expiry timer when applying a change', function () {
    $config = new ServerConfig(str_repeat('x', 32));
    $loop = Mockery::mock(LoopInterface::class);
    $registry = new SubscriptionRegistry($config, new Hub, $loop);
    $connection = new HeldConnection(new ThroughStream, 4096, null);
    $connection->release();
    $now = time();
    $first = Mockery::mock(TimerInterface::class);
    $second = Mockery::mock(TimerInterface::class);
    $loop->shouldReceive('addTimer')->once()->with(Mockery::on(fn ($delay) => $delay > 58 && $delay <= 60), Mockery::type(Closure::class))->andReturn($first)->ordered();
    $loop->shouldReceive('cancelTimer')->once()->with($first)->ordered();
    $loop->shouldReceive('addTimer')->once()->with(Mockery::on(fn ($delay) => $delay > 18 && $delay <= 20), Mockery::type(Closure::class))->andReturn($second)->ordered();
    $loop->shouldReceive('cancelTimer')->once()->with($second)->ordered();
    $control = $registry->register($connection, ['private-a'], [new Grant(['private-a'], $now + 60)], fn () => null);
    $handle = ControlCredential::verify($config->secret, $control)['handle'];

    expect($registry->apply($handle, 1, ['private-b'], [new Grant(['private-b'], $now + 20)], $now)->body['expires_at'])->toBe($now + 20)
        ->and($registry->apply($handle, 2, ['news'], [], $now)->body['expires_at'])->toBeNull();

    Mockery::close();
});

it('rejects expired whisper coverage while the expiry callback is pending', function () {
    $config = new ServerConfig(str_repeat('x', 32), clientEvents: true);
    $registry = new SubscriptionRegistry($config, new Hub, new StreamSelectLoop);
    $connection = new HeldConnection(new ThroughStream, 4096, null);
    $connection->release();
    $topic = 'private-room';
    $control = $registry->register($connection, [$topic], [new Grant([$topic], time())], fn () => null);
    $handle = ControlCredential::verify($config->secret, $control)['handle'];

    expect($registry->admitWhisper($handle))->toBeNull()
        ->and($registry->whisperCoverage($handle, $topic))->toBeNull();
});
