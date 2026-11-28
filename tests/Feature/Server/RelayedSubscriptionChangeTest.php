<?php

use Arttecs\Murmur\Contracts\SubscriptionRelay;
use Arttecs\Murmur\Server\Auth\ControlCredential;
use Arttecs\Murmur\Server\Auth\Grant;
use Arttecs\Murmur\Server\Relay\RedisSubscriptionRelay;
use Arttecs\Murmur\Tests\Support\CallbackSubscriptionAuthorizer;
use Arttecs\Murmur\Tests\Support\ServerHarness;
use Arttecs\Murmur\Tests\Support\SseReader;
use Clue\React\Redis\Factory;
use React\Http\Browser;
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
    $owner = ServerHarness::start(['subscriptionChangesPerMinute' => 1], relay: $ownerRelay);
    $receiver = ServerHarness::start(['allowedOrigins' => ['https://app.test']], authorizer: new CallbackSubscriptionAuthorizer(
        function ($token, $topics) use (&$calls) {
            $calls[] = [$token, $topics];

            return resolve(new Grant($topics, PHP_INT_MAX));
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
        ->and($calls)->toBe([['only-the-receiver-understands-this', ['private-sports']]]);
    $owner->publish('private-sports', 'score', 1);
    expect($reader->next()['event'])->toBe('score');

    expect($change(1)->getStatusCode())->toBe(409);
    expect($change(2)->getStatusCode())->toBe(429);
    $reader->close();
    $owner->pollHealth(0);
    expect($change(3)->getStatusCode())->toBe(404);
    expect($change(4)->getStatusCode())->toBe(404);
    expect($calls)->toHaveCount(4);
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

            return resolve(['status' => 422, 'body' => ['error' => 'invalid_token']]);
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
        ->and($change($credential)->getStatusCode())->toBe(429)
        ->and($calls)->toBe(1)
        ->and($relay->sent)->toBe([[$node, [
            'handle' => $handle,
            'rev' => 1,
            'topics' => ['private-news'],
            'grants' => [['topics' => ['private-news'], 'expires_at' => $expiry]],
        ]]]);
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
        expect($change($missing, str_repeat('1', 32))->getStatusCode())->toBe(404)
            ->and($change($missing, str_repeat('2', 32))->getStatusCode())->toBe(404)
            ->and($calls)->toBe(1)
            ->and($server->metrics()->value('murmur_relay_timeouts_total'))->toBeNull();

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
