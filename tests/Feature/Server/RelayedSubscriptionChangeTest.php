<?php

use Arttecs\Murmur\Console\Commands\WorkerCommand;
use Arttecs\Murmur\Contracts\MetricsStore;
use Arttecs\Murmur\Contracts\SubscriptionRelay;
use Arttecs\Murmur\Metrics\Snapshot;
use Arttecs\Murmur\Server\Auth\ControlCredential;
use Arttecs\Murmur\Server\Auth\Grant;
use Arttecs\Murmur\Server\Auth\TokenIssuer;
use Arttecs\Murmur\Server\Metrics;
use Arttecs\Murmur\Server\Relay\RedisSubscriptionRelay;
use Arttecs\Murmur\Server\Relay\RelayEnvelope;
use Arttecs\Murmur\Tests\Support\CallbackSubscriptionAuthorizer;
use Arttecs\Murmur\Tests\Support\InMemorySubscriptionRelay;
use Arttecs\Murmur\Tests\Support\ServerHarness;
use Arttecs\Murmur\Tests\Support\SseReader;
use Clue\React\Redis\Factory;
use React\Http\Browser;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;

use function React\Async\await;
use function React\Async\delay;
use function React\Promise\resolve;
use function React\Promise\Timer\timeout;

it('relays a private join, returns the owner responses and caches a closed handle', function () {
    $url = getenv('MURMUR_TEST_REDIS_URL') ?: 'redis://127.0.0.1:6379';
    $client = (new Factory)->createLazyClient($url);
    try {
        await(timeout($client->ping(), 3));
    } catch (Throwable $error) {
        if (getenv('CI') !== false) {
            throw $error;
        }

        $this->markTestSkipped('Redis is unreachable.');
    } finally {
        $client->close();
    }

    $prefix = 'murmur:test:'.bin2hex(random_bytes(16));
    $ownerRelay = new RedisSubscriptionRelay($url, $prefix);
    $receivingRelay = new RedisSubscriptionRelay($url, $prefix);
    $calls = [];
    $expiry = time() + 3600;
    $owner = ServerHarness::start(['subscriptionChangesPerMinute' => 1], relay: $ownerRelay);
    $receiver = ServerHarness::start(['allowedOrigins' => ['https://app.test']], authorizer: new CallbackSubscriptionAuthorizer(
        function ($token, $topics) use (&$calls, $expiry) {
            $calls[] = [$token, $topics];

            return resolve(new Grant($topics, $expiry));
        },
    ), relay: $receivingRelay);

    for ($attempt = 0; $attempt < 100 && (! $ownerRelay->healthy() || ! $receivingRelay->healthy()); $attempt++) {
        delay(0.01);
    }

    $reader = SseReader::open($owner->url('/sse?topics=news'));
    $reader->next();
    $control = json_decode($reader->next()['data'], true)['control'];
    $reader->attached();

    $change = fn (int $rev) => await((new Browser)->withRejectErrorResponse(false)->post(
        $receiver->url('/sse/subscriptions'),
        ['Authorization' => 'Bearer '.$control, 'Origin' => 'https://app.test'],
        json_encode(['rev' => $rev, 'topics' => ['private-sports'], 'tokens' => ['only-the-receiver-understands-this']]),
    ));

    $response = $change(1);
    expect($response->getStatusCode())->toBe(200)
        ->and($response->getHeaderLine('Access-Control-Allow-Origin'))->toBe('https://app.test')
        ->and(json_decode((string) $response->getBody(), true))->toBe([
            'rev' => 1,
            'topics' => ['private-sports'],
            'denied' => [],
            'expires_at' => $expiry,
            'position' => null,
        ])
        ->and($calls)->toBe([['only-the-receiver-understands-this', ['private-sports']]]);
    $owner->publish('private-sports', 'score', 1);
    expect($reader->next()['event'])->toBe('score');

    $conflict = $change(1);
    expect($conflict->getStatusCode())->toBe(409)
        ->and(json_decode((string) $conflict->getBody(), true))->toBe(['error' => 'stale_revision', 'rev' => 1, 'topics' => ['private-sports']])
        ->and($conflict->hasHeader('Retry-After'))->toBeFalse();
    $limited = $change(2);
    expect($limited->getStatusCode())->toBe(429)
        ->and((string) $limited->getBody())->toBe('')
        ->and($limited->getHeaderLine('Retry-After'))->toBe('60');
    $reader->close();
    $owner->pollHealth(0);
    expect($change(3)->getStatusCode())->toBe(404);
    expect($change(4)->getStatusCode())->toBe(404);
    expect($calls)->toHaveCount(4)
        ->and($owner->metrics()->value('murmur_subscription_changes_served_total', ['path' => 'local']))->toBeNull()
        ->and($receiver->metrics()->value('murmur_subscription_changes_served_total', ['path' => 'relay']))->toBe(4)
        ->and($receiver->metrics()->value('murmur_subscription_changes_served_total', ['path' => 'unanswered']))->toBe(1);
});

it('checks the credential and receiving limit before authorizing or relaying', function () {
    $relay = new class implements SubscriptionRelay
    {
        /** Record what the server sends to the relay. */
        public array $sent = [];

        /** This fixture sends outgoing changes only. */
        public function listen(string $node, callable $handler): void {}

        /** Simulate an owner returning an invalid-token response. */
        public function send(string $node, array $request, float $timeoutSeconds): PromiseInterface
        {
            $this->sent[] = [$node, $request];

            return resolve((new RelayEnvelope('test-secret-with-at-least-32-bytes'))->reply($request, ['status' => 422, 'body' => ['error' => 'invalid_token']]));
        }

        /** Expose simulated transport health. */
        public function healthy(): bool
        {
            return true;
        }

        /** The fixture owns no transport resources. */
        public function close(): void {}
    };
    $calls = 0;
    $expiry = time() + 60;
    $receiver = ServerHarness::start(['subscriptionChangesPerMinute' => 1], authorizer: new CallbackSubscriptionAuthorizer(
        function () use (&$calls, $expiry) {
            $calls++;

            return resolve(new Grant(['private-news'], $expiry));
        },
    ), relay: $relay);

    $node = str_repeat('a', 16);
    $handle = str_repeat('b', 32);
    $credential = ControlCredential::issue('test-secret-with-at-least-32-bytes', $node, $handle);
    $change = fn (string $bearer) => await((new Browser)->withRejectErrorResponse(false)->post(
        $receiver->url('/sse/subscriptions'),
        ['Authorization' => 'Bearer '.$bearer],
        '{"rev":1,"topics":["private-news"],"tokens":["private-token"]}',
    ));

    expect($change($credential.'x')->getStatusCode())->toBe(401)
        ->and($calls)->toBe(0)
        ->and($relay->sent)->toBe([]);
    $reply = $change($credential);
    expect($reply->getStatusCode())->toBe(422)
        ->and((string) $reply->getBody())->toBe('{"error":"invalid_token"}')
        ->and($reply->hasHeader('Retry-After'))->toBeFalse()
        ->and($change($credential)->getStatusCode())->toBe(429)
        ->and($calls)->toBe(1)
        ->and(array_column($relay->sent, 0))->toBe([$node])
        ->and((new RelayEnvelope('test-secret-with-at-least-32-bytes'))->verifyRequest($node, $relay->sent[0][1]))->toBe([
            'handle' => $handle,
            'rev' => 1,
            'topics' => ['private-news'],
            'grants' => [['topics' => ['private-news'], 'expires_at' => $expiry]],
        ]);
});

it('caches a missing Redis listener and counts an elapsed reply deadline', function () {
    $url = getenv('MURMUR_TEST_REDIS_URL') ?: 'redis://127.0.0.1:6379';
    $client = (new Factory)->createLazyClient($url);

    try {
        try {
            await(timeout($client->ping(), 3));
        } catch (Throwable $error) {
            if (getenv('CI') !== false) {
                throw $error;
            }

            $this->markTestSkipped('Redis is unreachable.');
        }

        $prefix = 'murmur:test:'.bin2hex(random_bytes(16));
        $relay = new RedisSubscriptionRelay($url, $prefix);
        $calls = 0;
        $server = ServerHarness::start(['relayTimeoutSeconds' => 0.05], authorizer: new CallbackSubscriptionAuthorizer(
            function () use (&$calls) {
                $calls++;

                return resolve(new Grant([], PHP_INT_MAX));
            },
        ), relay: $relay);

        for ($attempt = 0; $attempt < 100 && ! $relay->healthy(); $attempt++) {
            delay(0.01);
        }

        $browser = (new Browser)->withRejectErrorResponse(false);
        $change = function (string $node, string $handle) use ($server, $browser) {
            $credential = ControlCredential::issue('test-secret-with-at-least-32-bytes', $node, $handle);

            return await($browser->post($server->url('/sse/subscriptions'), ['Authorization' => 'Bearer '.$credential], '{"rev":1,"topics":["news"]}'));
        };

        $missing = str_repeat('d', 16);
        $started = hrtime(true);
        expect($change($missing, str_repeat('1', 32))->getStatusCode())->toBe(404)
            ->and($change($missing, str_repeat('2', 32))->getStatusCode())->toBe(404)
            ->and($calls)->toBe(1)
            ->and($server->metrics()->value('murmur_relay_timeouts_total'))->toBe(0);

        expect((hrtime(true) - $started) / 1e9)->toBeLessThan(1.0);

        $silent = str_repeat('e', 16);
        await(timeout($client->subscribe($prefix.':'.$silent), 3));
        expect($change($silent, str_repeat('3', 32))->getStatusCode())->toBe(404)
            ->and($calls)->toBe(2)
            ->and($server->metrics()->value('murmur_relay_timeouts_total'))->toBe(1)
            ->and($server->metrics()->value('murmur_relay_healthy'))->toBe(1);
    } finally {
        $client->close();
    }
});

it('falls back to reconnecting when no subscription relay is configured', function () {
    $server = ServerHarness::start();
    $credential = ControlCredential::issue('test-secret-with-at-least-32-bytes', str_repeat('a', 16), str_repeat('b', 32));
    $response = await((new Browser)->withRejectErrorResponse(false)->post(
        $server->url('/sse/subscriptions'),
        ['Authorization' => 'Bearer '.$credential],
        '{"rev":1,"topics":["news"]}',
    ));

    expect($response->getStatusCode())->toBe(404)
        ->and((string) $response->getBody())->toBe('{"error":"connection_not_found"}');
});

it('accepts a relay server snapshot in the metrics worker', function () {
    $server = ServerHarness::start(relay: new RedisSubscriptionRelay('redis://127.0.0.1:6379', 'murmur:test:'.bin2hex(random_bytes(16))));
    $samples = $server->metrics()->snapshot();
    $data = json_decode(json_encode([
        'type' => 'metrics',
        'node' => 'test-node',
        'recorded_at' => time(),
        'samples' => Snapshot::encodeSamples($samples),
    ], JSON_THROW_ON_ERROR), flags: JSON_THROW_ON_ERROR);
    $store = Mockery::mock(MetricsStore::class);
    $store->shouldReceive('put')->with('test-node', $data->recorded_at, $samples)->once();
    $worker = new WorkerCommand;
    $write = new ReflectionMethod($worker, 'writeSnapshot');

    expect($write->invoke($worker, $store, $data))->toBeTrue()
        ->and(array_diff(array_column($samples, 'name'), Metrics::names()))->toBe([]);
});

it('enforces a handler deadline even if a relay never settles', function () {
    $relay = new InMemorySubscriptionRelay(fn () => (new Deferred)->promise());
    $server = ServerHarness::start(['relayTimeoutSeconds' => 0.02], relay: $relay);
    $credential = ControlCredential::issue('test-secret-with-at-least-32-bytes', str_repeat('a', 16), str_repeat('b', 32));
    $request = (new Browser)->withRejectErrorResponse(false)->post(
        $server->url('/sse/subscriptions'),
        ['Authorization' => 'Bearer '.$credential],
        '{"rev":1,"topics":["news"]}',
    );

    $response = await(timeout($request, 0.5));
    expect($response->getStatusCode())->toBe(404)
        ->and($server->metrics()->value('murmur_relay_timeouts_total'))->toBe(1);
});

it('bounds authorization and relay sends across distinct dead handles', function () {
    $relay = new InMemorySubscriptionRelay(fn ($node, $request) => (new RelayEnvelope('test-secret-with-at-least-32-bytes'))->reply($request, ['status' => 404, 'body' => ['error' => 'connection_not_found']]));
    $calls = 0;
    $server = ServerHarness::start(['relaySendsPerMinute' => 2], authorizer: new CallbackSubscriptionAuthorizer(function () use (&$calls) {
        $calls++;

        return resolve(new Grant(['news'], PHP_INT_MAX));
    }), relay: $relay);
    $browser = (new Browser)->withRejectErrorResponse(false);

    for ($handle = 1; $handle <= 4; $handle++) {
        $credential = ControlCredential::issue('test-secret-with-at-least-32-bytes', str_repeat('a', 16), str_pad((string) $handle, 32, '0', STR_PAD_LEFT));
        $response = await($browser->post($server->url('/sse/subscriptions'), ['Authorization' => 'Bearer '.$credential], '{"rev":1,"topics":["news"]}'));
        expect($response->getStatusCode())->toBe(404)
            ->and((string) $response->getBody())->toBe('{"error":"connection_not_found"}');
    }

    expect($calls)->toBe(2)->and($relay->sent)->toHaveCount(2);
});

it('ignores an unauthenticated owner reply', function () {
    $relay = new InMemorySubscriptionRelay(fn () => [
        'status' => 200,
        'body' => ['rev' => 1, 'topics' => ['news'], 'denied' => [], 'expires_at' => null, 'position' => null],
    ]);
    $server = ServerHarness::start(relay: $relay);
    $credential = ControlCredential::issue('test-secret-with-at-least-32-bytes', str_repeat('a', 16), str_repeat('b', 32));

    $response = await((new Browser)->withRejectErrorResponse(false)->post(
        $server->url('/sse/subscriptions'),
        ['Authorization' => 'Bearer '.$credential],
        '{"rev":1,"topics":["news"]}',
    ));

    expect($response->getStatusCode())->toBe(404);
});

it('accepts unknown authenticated fields and replies to invalid authenticated requests', function () {
    $relay = new InMemorySubscriptionRelay;
    $owner = ServerHarness::start(relay: $relay);
    $envelope = new RelayEnvelope('test-secret-with-at-least-32-bytes');
    $fields = ['handle' => str_repeat('b', 32), 'rev' => 1, 'topics' => ['news'], 'grants' => [], 'future' => true];
    $request = $envelope->request(str_repeat('a', 16), $relay->node, $fields);
    $invalid = $envelope->request(str_repeat('a', 16), $relay->node, ['grants' => [['topics' => [], 'expires_at' => 1]]] + $fields);

    expect($envelope->verifyReply($request, ($relay->handler)($request)))->toBe(['status' => 404, 'body' => ['error' => 'connection_not_found'], 'retryAfter' => null])
        ->and($envelope->verifyReply($invalid, ($relay->handler)($invalid)))->toBe(['status' => 404, 'body' => ['error' => 'connection_not_found'], 'retryAfter' => null, 'invalid_request' => true]);
    expect($owner->metrics()->value('murmur_errors_total'))->toBe(1);
});

it('expires a missing node entry and retains a confirmed dead handle', function () {
    $missing = str_repeat('a', 16);
    $present = str_repeat('b', 16);
    $envelope = new RelayEnvelope('test-secret-with-at-least-32-bytes');
    $relay = new InMemorySubscriptionRelay(fn ($node, $request) => $node === $missing
        ? null
        : $envelope->reply($request, ['status' => 404, 'body' => ['error' => 'connection_not_found']]));
    $server = ServerHarness::start(relay: $relay);
    $change = function (string $node) use ($server) {
        $credential = ControlCredential::issue('test-secret-with-at-least-32-bytes', $node, str_repeat('c', 32));

        return await((new Browser)->withRejectErrorResponse(false)->post(
            $server->url('/sse/subscriptions'),
            ['Authorization' => 'Bearer '.$credential],
            '{"rev":1,"topics":["news"]}',
        ));
    };

    foreach ([$missing, $present, $missing, $present] as $node) {
        expect($change($node)->getStatusCode())->toBe(404);
    }
    expect(array_column($relay->sent, 0))->toBe([$missing, $present]);

    delay(5.05);
    expect($change($missing)->getStatusCode())->toBe(404)
        ->and($change($present)->getStatusCode())->toBe(404)
        ->and(array_column($relay->sent, 0))->toBe([$missing, $present, $missing]);
});

it('drops an unauthenticated change addressed to a known stream', function () {
    $relay = new InMemorySubscriptionRelay;
    $owner = ServerHarness::start(relay: $relay);
    $reader = SseReader::open($owner->url('/sse?topics=news'));
    $reader->next();
    $control = json_decode($reader->next()['data'], true)['control'];
    $reader->attached();
    $credential = ControlCredential::verify('test-secret-with-at-least-32-bytes', $control);
    $request = [
        'handle' => $credential['handle'],
        'rev' => 1,
        'topics' => ['sports'],
        'grants' => [],
        'from' => str_repeat('a', 16),
        'to' => $relay->node,
        'nonce' => str_repeat('b', 32),
        'mac' => 'invalid',
    ];

    expect(fn () => ($relay->handler)($request))->toThrow(InvalidArgumentException::class);
    $owner->publish('news', 'unchanged', 1);
    expect($reader->next()['event'])->toBe('unchanged');
});

it('round-trips presence over a JSON-only relay with or without membership on the owner', function (bool $enabled) {
    $ownerRelay = new InMemorySubscriptionRelay;
    $owner = ServerHarness::start(['presence' => $enabled], relay: $ownerRelay);
    $receiver = ServerHarness::start(relay: new InMemorySubscriptionRelay(
        fn (string $node, array $request) => ($ownerRelay->handler)(json_decode(json_encode($request, JSON_THROW_ON_ERROR), true, flags: JSON_THROW_ON_ERROR)),
    ));
    $reader = SseReader::open($owner->url('/sse?topics=news'));
    $reader->next();
    $control = json_decode($reader->next()['data'], true)['control'];
    $reader->attached();
    $token = (new TokenIssuer('test-secret-with-at-least-32-bytes'))->issue(['presence-room'], 60, [
        'id' => 'member',
        'info' => (object) ['z' => [(object) ['b' => 3, 'a' => 1]], 'a' => (object) []],
    ]);
    $reply = await((new Browser)->post(
        $receiver->url('/sse/subscriptions'),
        ['Authorization' => 'Bearer '.$control],
        json_encode(['rev' => 1, 'topics' => ['news', 'presence-room'], 'tokens' => [$token]], JSON_THROW_ON_ERROR),
    ));
    expect(json_decode((string) $reply->getBody(), true))->toMatchArray([
        'topics' => ['news', 'presence-room'],
        'denied' => [],
    ]);
    if ($enabled) {
        do {
            $snapshot = $reader->next();
        } while ($snapshot['event'] !== 'murmur.presence.members');
        expect(json_decode($snapshot['data'])->members[0]->info->a)->toBeInstanceOf(stdClass::class);
    } else {
        $owner->publish('presence-room', 'updated');
        expect($reader->next()['event'])->toBe('updated');
    }
})->with([true, false]);

it('rejects a signed relayed member whose JSON exceeds the depth limit', function () {
    $relay = new InMemorySubscriptionRelay;
    ServerHarness::start(relay: $relay);
    $envelope = new RelayEnvelope('test-secret-with-at-least-32-bytes');
    $member = '{"id":"member","info":'.str_repeat('[', 40).'"leaf"'.str_repeat(']', 40).'}';
    $request = $envelope->request(str_repeat('a', 16), $relay->node, [
        'handle' => str_repeat('a', 32), 'rev' => 1, 'topics' => ['presence-room'],
        'grants' => [['topics' => ['presence-room'], 'expires_at' => time() + 60, 'member' => $member]],
    ]);
    $reply = $envelope->verifyReply($request, ($relay->handler)($request));
    expect($reply['invalid_request'] ?? false)->toBeTrue();
});
