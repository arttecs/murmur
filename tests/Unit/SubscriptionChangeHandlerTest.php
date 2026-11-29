<?php

use Arttecs\Murmur\Server\Auth\ControlCredential;
use Arttecs\Murmur\Server\Auth\Grant;
use Arttecs\Murmur\Server\ChangeResult;
use Arttecs\Murmur\Server\Http\SubscriptionChangeHandler;
use Arttecs\Murmur\Server\Http\WhisperHandler;
use Arttecs\Murmur\Server\Hub;
use Arttecs\Murmur\Server\Metrics;
use Arttecs\Murmur\Server\Relay\RelayEnvelope;
use Arttecs\Murmur\Server\ServerConfig;
use Arttecs\Murmur\Server\SubscriptionRegistry;
use Arttecs\Murmur\Tests\Support\CallbackSubscriptionAuthorizer;
use Arttecs\Murmur\Tests\Support\InMemorySubscriptionRelay;
use React\EventLoop\Loop;
use React\Http\Message\ServerRequest;
use React\Promise\Deferred;
use React\Socket\ConnectionInterface;

use function React\Async\await;
use function React\Promise\resolve;

it('caps pending remote changes and releases a slot when a send settles', function () {
    $config = new ServerConfig('test-secret-with-at-least-32-bytes', relayTimeoutSeconds: 10);
    $registry = new SubscriptionRegistry($config, new Hub, Loop::get());
    $waiters = [];
    $relay = new InMemorySubscriptionRelay(function () use (&$waiters) {
        $waiters[] = $deferred = new Deferred;

        return $deferred->promise();
    });
    $relay->listen($registry->node, fn () => []);
    $authorizer = new CallbackSubscriptionAuthorizer(fn () => resolve(new Grant(['news'], PHP_INT_MAX)));
    $handler = new SubscriptionChangeHandler($config, $registry, $authorizer, fn () => true, relay: $relay);
    $client = Mockery::mock(ConnectionInterface::class);
    $client->shouldReceive('isWritable')->andReturn(true);
    $node = str_repeat('a', 16);
    $submit = function (int $handle) use ($config, $handler, $client, $node) {
        $credential = ControlCredential::issue($config->secret, $node, str_pad((string) $handle, 32, '0', STR_PAD_LEFT));

        return $handler(new ServerRequest('POST', '/sse/subscriptions', ['Authorization' => 'Bearer '.$credential], '{"rev":1,"topics":["news"]}'), $client);
    };
    $promises = [];

    try {
        for ($handle = 1; $handle <= 1000; $handle++) {
            $promises[] = $submit($handle);
        }
        $overflow = $submit(1001);
        expect($waiters)->toHaveCount(1000)
            ->and(await(resolve($overflow))->getStatusCode())->toBe(404);

        $envelope = new RelayEnvelope($config->secret);
        $waiters[0]->resolve($envelope->reply($relay->sent[0][1], ['status' => 503]));
        expect(await($promises[0])->getStatusCode())->toBe(503);
        $submit(1002);
        expect($waiters)->toHaveCount(1001);
    } finally {
        foreach ($waiters as $waiter) {
            $waiter->resolve(null);
        }
    }
});

it('rejects changes on both sides of a relay during shutdown', function () {
    $config = new ServerConfig('test-secret-with-at-least-32-bytes');
    $registry = new SubscriptionRegistry($config, new Hub, Loop::get());
    $authorizer = new CallbackSubscriptionAuthorizer(fn () => resolve(new Grant(['news'], PHP_INT_MAX)));
    $relay = new InMemorySubscriptionRelay;
    $handler = new SubscriptionChangeHandler($config, $registry, $authorizer, fn () => false, relay: $relay);
    $envelope = new RelayEnvelope($config->secret);
    $node = str_repeat('a', 16);
    $handle = str_repeat('b', 32);
    $credential = ControlCredential::issue($config->secret, $node, $handle);
    $client = Mockery::mock(ConnectionInterface::class);
    $client->shouldReceive('isWritable')->andReturn(true);
    $response = $handler(new ServerRequest('POST', '/sse/subscriptions', ['Authorization' => 'Bearer '.$credential], '{"rev":1,"topics":["news"]}'), $client);
    expect($response->getStatusCode())->toBe(503)->and($relay->sent)->toBe([]);

    $request = $envelope->request($node, $registry->node, ['handle' => $handle, 'rev' => 1, 'topics' => ['news'], 'grants' => []]);
    expect($envelope->verifyReply($request, $handler->receive($request)))->toBe(['status' => 503, 'body' => null, 'retryAfter' => null]);
});

it('bounds relay work even when dead handles overflow the lookup tables', function () {
    $config = new ServerConfig('test-secret-with-at-least-32-bytes', relaySendsPerMinute: 2);
    $registry = new SubscriptionRegistry($config, new Hub, Loop::get());
    $calls = 0;
    $authorizer = new CallbackSubscriptionAuthorizer(function () use (&$calls) {
        $calls++;

        return resolve(new Grant(['news'], PHP_INT_MAX));
    });
    $envelope = new RelayEnvelope($config->secret);
    $relay = new InMemorySubscriptionRelay(fn ($node, $request) => $envelope->reply($request, ['status' => 404, 'body' => ['error' => 'connection_not_found']]));
    $relay->listen($registry->node, fn () => []);
    $handler = new SubscriptionChangeHandler($config, $registry, $authorizer, fn () => true, relay: $relay, relayTableCapacity: 1);
    $client = Mockery::mock(ConnectionInterface::class);
    $client->shouldReceive('isWritable')->andReturn(true);

    foreach (['a', 'b', 'c', 'a', 'b', 'c'] as $handle) {
        $credential = ControlCredential::issue($config->secret, str_repeat('d', 16), str_repeat($handle, 32));
        $reply = $handler(new ServerRequest('POST', '/sse/subscriptions', ['Authorization' => 'Bearer '.$credential], '{"rev":1,"topics":["news"]}'), $client);
        expect(await(resolve($reply))->getStatusCode())->toBe(404);
    }
    expect($calls)->toBe(2)->and($relay->sent)->toHaveCount(2);
});

it('releases a timed out relay slot without counting a disconnected client', function () {
    $config = new ServerConfig('test-secret-with-at-least-32-bytes', relayTimeoutSeconds: 0.02);
    $registry = new SubscriptionRegistry($config, new Hub, Loop::get());
    $metrics = new Metrics;
    $relay = new InMemorySubscriptionRelay(fn () => (new Deferred)->promise());
    $relay->listen($registry->node, fn () => []);
    $authorizer = new CallbackSubscriptionAuthorizer(fn () => resolve(new Grant(['news'], PHP_INT_MAX)));
    $handler = new SubscriptionChangeHandler($config, $registry, $authorizer, fn () => true, $metrics, $relay);
    $client = Mockery::mock(ConnectionInterface::class);
    $client->shouldReceive('isWritable')->andReturn(false);
    $credential = ControlCredential::issue($config->secret, str_repeat('a', 16), str_repeat('b', 32));
    $request = new ServerRequest('POST', '/sse/subscriptions', ['Authorization' => 'Bearer '.$credential], '{"rev":1,"topics":["news"]}');
    $pending = new ReflectionProperty($handler, 'pending');
    $reply = $handler($request, $client);

    expect($pending->getValue($handler))->toBe(1)
        ->and(await($reply)->getStatusCode())->toBe(404)
        ->and($pending->getValue($handler))->toBe(0)
        ->and($metrics->value('murmur_subscription_changes_served_total', ['path' => 'unanswered']))->toBeNull()
        ->and($metrics->value('murmur_relay_timeouts_total'))->toBe(1);
});

it('answers not found without blaming the owner while its own relay is unhealthy', function () {
    $config = new ServerConfig('test-secret-with-at-least-32-bytes');
    $registry = new SubscriptionRegistry($config, new Hub, Loop::get());
    $relay = new InMemorySubscriptionRelay;
    $authorizer = new CallbackSubscriptionAuthorizer(fn () => resolve(new Grant(['news'], PHP_INT_MAX)));
    $handler = new SubscriptionChangeHandler($config, $registry, $authorizer, fn () => true, relay: $relay);
    $client = Mockery::mock(ConnectionInterface::class);
    $client->shouldReceive('isWritable')->andReturn(true);
    $node = str_repeat('a', 16);
    $submit = function (int $handle) use ($config, $handler, $client, $node) {
        $credential = ControlCredential::issue($config->secret, $node, str_pad((string) $handle, 32, '0', STR_PAD_LEFT));

        return await(resolve($handler(new ServerRequest('POST', '/sse/subscriptions', ['Authorization' => 'Bearer '.$credential], '{"rev":1,"topics":["news"]}'), $client)));
    };

    expect($relay->healthy())->toBeFalse()
        ->and($submit(1)->getStatusCode())->toBe(404)
        ->and($relay->sent)->toBe([]);

    $relay->listen($registry->node, fn () => []);

    expect($submit(2)->getStatusCode())->toBe(404)
        ->and($relay->sent)->toHaveCount(1);
});

it('rejects supervised whispers received through an application relay', function () {
    $config = new ServerConfig('test-secret-with-at-least-32-bytes', clientEvents: true);
    $registry = new SubscriptionRegistry($config, new Hub, Loop::get());
    $whisper = Mockery::mock(WhisperHandler::class);
    $whisper->shouldReceive('awaitsAdmission')->andReturn(true);
    $whisper->shouldReceive('receive')->once()->andReturn(resolve(new ChangeResult(202)));
    $handler = new SubscriptionChangeHandler($config, $registry, new CallbackSubscriptionAuthorizer(fn () => []),
        fn () => true, whisper: $whisper);
    $envelope = new RelayEnvelope($config->secret);
    $request = $envelope->request(str_repeat('a', 16), $registry->node, ['type' => 'whisper']);

    expect($envelope->verifyReply($request, $handler->receive($request))['invalid_request'])->toBeTrue()
        ->and($envelope->verifyReply($request, await($handler->receiveChannel($request))))->toBe((new ChangeResult(202))->toArray());
});
