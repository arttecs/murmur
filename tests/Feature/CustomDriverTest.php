<?php

use Arttecs\Murmur\Console\Commands\ServeCommand;
use Arttecs\Murmur\Contracts\EventLog;
use Arttecs\Murmur\Contracts\Publisher;
use Arttecs\Murmur\Exceptions\PublishFailed;
use Arttecs\Murmur\Facades\Murmur;
use Arttecs\Murmur\MurmurManager;
use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\Log\MemoryEventLog;
use Arttecs\Murmur\Server\Relay\RedisSubscriptionRelay;
use Arttecs\Murmur\Tests\Support\FakePublisher;
use Arttecs\Murmur\Tests\Support\ServerHarness;
use Arttecs\Murmur\Tests\Support\SlowReplayLog;
use Illuminate\Contracts\Foundation\Application;
use Illuminate\Support\ServiceProvider;
use Symfony\Component\Console\Input\ArrayInput;

it('publishes through a custom driver registered during provider boot', function () {
    config(['murmur.driver' => 'custom_1-driver']);
    $publisher = new FakePublisher;
    $this->app->instance(FakePublisher::class, $publisher);
    $this->app->register(new class($this->app) extends ServiceProvider
    {
        public function boot(): void
        {
            Murmur::extend(
                'custom_1-driver',
                fn (Application $app): Publisher => $app->make(FakePublisher::class),
                fn (Application $app): EventLog => new MemoryEventLog,
            );
        }
    });

    Murmur::publish('news', 'updated', ['count' => 1]);

    expect($publisher->events)->toEqual([new Event('news', 'updated', ['count' => 1])]);
    expect(app(Publisher::class))->toBe($publisher);
});

it('resolves the manager without a valid signing secret until it is needed', function () {
    config(['murmur.secret' => null]);

    expect(app(MurmurManager::class)->publicUrl())->toBe('http://127.0.0.1:8080');
    expect(fn () => Murmur::token(['private-news']))->toThrow(InvalidArgumentException::class, 'at least 32 bytes');
});

it('uses the custom server log and only enables publishing to an in-memory log', function (bool $memory) {
    config(['murmur.driver' => 'custom']);
    $log = $memory ? new MemoryEventLog : new SlowReplayLog(0.01);
    $this->app->instance(EventLog::class, $log);
    Murmur::extend(
        'custom',
        fn (Application $app): Publisher => new FakePublisher,
        fn (Application $app): EventLog => $app->make(EventLog::class),
    );

    $command = app(ServeCommand::class);
    $command->setInput(new ArrayInput([], $command->getDefinition()));
    expect($command->makeLog())->toBe($log);
    expect($command->makeConfig()->publishEnabled)->toBeTrue();

    $h = ServerHarness::start(['publishEnabled' => $command->makeConfig()->publishEnabled], $log);
    expect($h->publish('news', 'updated')->getStatusCode())->toBe($memory ? 202 : 404);
})->with([true, false]);

it('rejects reserved and malformed custom driver names', function (string $driver) {
    expect(fn () => Murmur::extend(
        $driver,
        fn (Application $app): Publisher => new FakePublisher,
        fn (Application $app): EventLog => new MemoryEventLog,
    ))->toThrow(InvalidArgumentException::class);
})->with(['http', 'redis', '', 'CamelCase', 'custom driver', 'custom/driver', "custom\n"]);

it('keeps the unsupported driver errors for both factories', function () {
    config(['murmur.driver' => 'carrier-pigeon']);

    expect(fn () => app(Publisher::class))
        ->toThrow(InvalidArgumentException::class, 'Unsupported Murmur publisher driver [carrier-pigeon].');
    expect(fn () => app(ServeCommand::class)->makeLog())
        ->toThrow(InvalidArgumentException::class, 'Unsupported Murmur server driver [carrier-pigeon].');
});

it('provides a relay for Redis and supports an optional relay factory', function () {
    $manager = app(MurmurManager::class);
    config(['murmur.driver' => 'http']);
    expect($manager->subscriptionRelay())->toBeNull();
    config(['murmur.driver' => 'redis']);
    $relay = $manager->subscriptionRelay();
    expect($relay)->toBeInstanceOf(RedisSubscriptionRelay::class);
    config(['murmur.driver' => 'custom']);
    expect($manager->subscriptionRelay())->toBeNull();
    Murmur::relayUsing(fn (Application $app) => $relay);
    expect($manager->subscriptionRelay())->toBe($relay);
    $relay->close();
});

it('uses the configured Redis subscription relay address and bounds envelope size', function () {
    config([
        'murmur.driver' => 'redis',
        'murmur.redis.url' => 'redis://127.0.0.1:6380',
        'murmur.redis.relay_prefix' => 'custom:relay',
        'murmur.server.max_topics_per_connection' => 2,
    ]);
    $relay = app(MurmurManager::class)->subscriptionRelay();
    expect((new ReflectionProperty($relay, 'redisUrl'))->getValue($relay))->toBe('redis://127.0.0.1:6380')
        ->and((new ReflectionMethod($relay, 'channel'))->invoke($relay, str_repeat('a', 16)))->toBe('custom:relay:'.str_repeat('a', 16));

    $handler = new ReflectionProperty($relay, 'handler');
    $calls = 0;
    $handler->setValue($relay, function () use (&$calls): array {
        $calls++;

        return [];
    });
    $receive = new ReflectionMethod($relay, 'receive');
    $receive->invoke($relay, json_encode([
        'type' => 'request',
        'id' => str_repeat('a', 32),
        'from' => str_repeat('b', 16),
        'payload' => ['padding' => str_repeat('x', 32_000)],
    ], JSON_THROW_ON_ERROR));
    expect($calls)->toBe(0);
    $relay->close();
});

it('rejects an invalid Redis relay prefix', function (string $prefix) {
    expect(fn () => new RedisSubscriptionRelay('redis://127.0.0.1:6379', $prefix))
        ->toThrow(InvalidArgumentException::class, 'relay prefix');
})->with(['', 'invalid prefix', "invalid\x7f"]);

it('reports the topics already published when a single-topic publisher fails part way', function () {
    config(['murmur.driver' => 'partial']);
    $publisher = new class implements Publisher
    {
        public array $topics = [];

        public function publish(Event $event): void
        {
            if ($event->topic === 'c') {
                throw new PublishFailed('The publish failed.', 503);
            }

            $this->topics[] = $event->topic;
        }
    };
    Murmur::extend('partial', fn (Application $app): Publisher => $publisher, fn (Application $app): EventLog => new MemoryEventLog);

    try {
        Murmur::publishToTopics(['a', 'b', 'c', 'd'], 'updated');
    } catch (PublishFailed $exception) {
        expect($exception->acceptedTopics())->toBe(['a', 'b']);
        expect($exception->isSafeToRetry())->toBeFalse();
        expect($exception->getCode())->toBe(503);
        expect($publisher->topics)->toBe(['a', 'b']);

        return;
    }

    $this->fail('The publish did not fail.');
});

it('keeps a first-topic failure of a single-topic publisher safe to retry', function () {
    config(['murmur.driver' => 'refusing']);
    $publisher = new class implements Publisher
    {
        public function publish(Event $event): void
        {
            throw new PublishFailed('The publish failed.', 503);
        }
    };
    Murmur::extend('refusing', fn (Application $app): Publisher => $publisher, fn (Application $app): EventLog => new MemoryEventLog);

    try {
        Murmur::publishToTopics(['a', 'b'], 'updated');
    } catch (PublishFailed $exception) {
        expect($exception->acceptedTopics())->toBe([]);
        expect($exception->isSafeToRetry())->toBeTrue();

        return;
    }

    $this->fail('The publish did not fail.');
});
