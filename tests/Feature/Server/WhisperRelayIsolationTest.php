<?php

use Arttecs\Murmur\Contracts\SubscriptionRelay;
use Arttecs\Murmur\Server\Auth\ControlCredential;
use Arttecs\Murmur\Server\Http\WhisperHandler;
use Arttecs\Murmur\Server\Hub;
use Arttecs\Murmur\Server\Log\RedisEventLog;
use Arttecs\Murmur\Server\Log\ReplicaEventLog;
use Arttecs\Murmur\Server\Metrics;
use Arttecs\Murmur\Server\Process\Channel;
use Arttecs\Murmur\Server\Relay\ChannelSubscriptionRelay;
use Arttecs\Murmur\Server\Relay\RedisSubscriptionRelay;
use Arttecs\Murmur\Server\Relay\RelayEnvelope;
use Arttecs\Murmur\Server\ServerConfig;
use Arttecs\Murmur\Server\SubscriptionRegistry;
use Arttecs\Murmur\Tests\Support\InMemorySubscriptionRelay;
use Arttecs\Murmur\Tests\Support\ServerHarness;
use Arttecs\Murmur\Tests\Support\SseReader;
use React\EventLoop\StreamSelectLoop;
use React\Http\Browser;
use React\Http\Message\ServerRequest;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;
use React\Stream\ThroughStream;

use function React\Async\await;
use function React\Async\delay;
use function React\Promise\resolve;
use function React\Promise\Timer\timeout;

function whisperRelayPair(array $config = [], array $ownerConfig = [], ?Closure $intercept = null, int $relayBytes = 65536): array
{
    [$client, $key, $url] = redisStream();
    $ownerRelay = new RedisSubscriptionRelay($url, $key, maxTopicsPerConnection: 1, maxWhisperBytes: 65536);
    $ingressRelay = new class($url, $key, maxTopicsPerConnection: 1, maxWhisperBytes: $relayBytes) extends RedisSubscriptionRelay
    {
        public ?Closure $intercept = null;

        public int $whispers = 0;

        public ?array $verifiedWhisperReply = null;

        public function send(string $node, array $request, float $timeoutSeconds): PromiseInterface
        {
            if (($request['type'] ?? null) === 'whisper') {
                $this->whispers++;
                if ($this->intercept !== null) {
                    return ($this->intercept)($request);
                }
            }

            $reply = parent::send($node, $request, $timeoutSeconds);
            if (($request['type'] ?? null) === 'whisper') {
                return $reply->then(function (?array $reply) use ($request): ?array {
                    $this->verifiedWhisperReply = $reply === null ? null
                        : (new RelayEnvelope('test-secret-with-at-least-32-bytes'))->verifyReply($request, $reply);

                    return $reply;
                });
            }

            return $reply;
        }
    };
    $ingressRelay->intercept = $intercept;
    $common = ['clientEvents' => true, 'relayPrefix' => $key, 'presence' => false];
    $owner = ServerHarness::start($ownerConfig + $config + $common, new RedisEventLog($url, $key), relay: $ownerRelay);
    $ingress = ServerHarness::start($config + $common, new RedisEventLog($url, $key), relay: $ingressRelay);
    for ($i = 0; $i < 100; $i++) {
        if ($ingressRelay->healthy() && $ownerRelay->healthy() && $ingressRelay->whisperHealthy() && $ownerRelay->whisperHealthy() && (int) await($client->pubsub('NUMSUB', $key.':whisper'))[1] >= 1) {
            break;
        }
        delay(0.01);
    }

    return [$owner, $ingress, $ingressRelay, $ownerRelay, $client, $key];
}

function whisperRelayControl(ServerHarness $node): string
{
    $reader = SseReader::open($node->url('/sse?topics=news,private-room&token='.rawurlencode($node->token(['private-room']))));
    $reader->next();
    $control = json_decode($reader->next()['data'], true)['control'];
    $reader->attached();

    return $control;
}

function relayWhisper(ServerHarness $node, string $control, string $body = '{"topic":"private-room","event":"client-typing","data":true}'): PromiseInterface
{
    return (new Browser)->withRejectErrorResponse(false)->post($node->url('/sse/whisper'), ['Authorization' => 'Bearer '.$control], $body);
}

function relayWhisperChange(ServerHarness $node, string $control, int $rev = 1): int
{
    return await((new Browser)->withRejectErrorResponse(false)->post($node->url('/sse/subscriptions'), [
        'Authorization' => 'Bearer '.$control,
    ], json_encode(['rev' => $rev, 'topics' => ['news']])))->getStatusCode();
}

it('keeps live changes working after a forwarded whisper is cancelled', function () {
    $started = new Deferred;
    $cancelled = new Deferred;
    [$owner, $ingress, $relay] = whisperRelayPair(intercept: function () use ($started, $cancelled) {
        $started->resolve(null);

        return (new Deferred(function (callable $resolve) use ($cancelled): void {
            $resolve(null);
            $cancelled->resolve(null);
        }))->promise();
    });
    $request = relayWhisper($ingress, whisperRelayControl($owner));
    $request->catch(static fn () => null);
    await(timeout($started->promise(), 1));
    $request->cancel();
    await(timeout($cancelled->promise(), 1));

    $relay->intercept = null;
    $unrelated = whisperRelayControl($owner);
    expect(relayWhisperChange($ingress, $unrelated))->toBe(200)
        ->and(await(relayWhisper($ingress, $unrelated))->getStatusCode())->toBe(403);
});

it('isolates the forwarded stream and node whisper budgets from live changes', function () {
    [$owner, $ingress, $relay] = whisperRelayPair(['whispersPerMinute' => 1, 'whisperSendsPerMinute' => 2, 'relaySendsPerMinute' => 2]);
    $control = whisperRelayControl($owner);
    expect(await(relayWhisper($ingress, $control))->getStatusCode())->toBe(202);
    $limited = await(relayWhisper($ingress, $control));
    expect($limited->getStatusCode())->toBe(429)->and($limited->getHeaderLine('Retry-After'))->not->toBeEmpty();
    expect($relay->whispers)->toBe(1);
    expect(await(relayWhisper($ingress, whisperRelayControl($owner)))->getStatusCode())->toBe(202);
    $limited = await(relayWhisper($ingress, whisperRelayControl($owner)));
    expect($limited->getStatusCode())->toBe(429)->and($limited->getHeaderLine('Retry-After'))->not->toBeEmpty();
    expect($relay->whispers)->toBe(2);
    expect(await(relayWhisper($owner, whisperRelayControl($owner)))->getStatusCode())->toBe(429);
    expect(relayWhisperChange($ingress, whisperRelayControl($ingress)))->toBe(200)
        ->and(relayWhisperChange($ingress, whisperRelayControl($owner)))->toBe(200);
});

it('keeps a disabled owner reachable for live changes during rolling enablement', function () {
    [$owner, $ingress, $relay] = whisperRelayPair(ownerConfig: ['clientEvents' => false]);
    $control = whisperRelayControl($owner);
    expect(relayWhisperChange($ingress, $control))->toBe(200);
    expect(await(relayWhisper($ingress, $control))->getStatusCode())->toBe(404)
        ->and(await(relayWhisper($ingress, $control))->getStatusCode())->toBe(404);
    expect($relay->whispers)->toBe(2)
        ->and($relay->verifiedWhisperReply['invalid_request'] ?? null)->toBeTrue()
        ->and(relayWhisperChange($ingress, $control, 2))->toBe(200);
});

it('relays a maximal binary request without growing its envelope from slash escaping', function () {
    [$owner, $ingress] = whisperRelayPair(['maxWhisperBytes' => 65536]);
    $control = whisperRelayControl($owner);
    expect(await(relayWhisper($ingress, $control, str_repeat("\xFF", 65536)))->getStatusCode())->toBe(400)
        ->and(await(relayWhisper($ingress, $control, str_repeat('x', 65537)))->getStatusCode())->toBe(413)
        ->and(relayWhisperChange($ingress, $control))->toBe(200);
});

it('refuses client events when a relay has no shared whisper fan-out', function () {
    expect(fn () => ServerHarness::start(['clientEvents' => true], relay: Mockery::mock(SubscriptionRelay::class)))
        ->toThrow(InvalidArgumentException::class, 'MURMUR_CLIENT_EVENTS');
});

it('returns 413 for a locally oversized relay envelope without marking the owner dead', function () {
    [$owner, $ingress, $relay] = whisperRelayPair(relayBytes: 64);
    $control = whisperRelayControl($owner);
    expect(await(relayWhisper($ingress, $control, str_repeat('x', 65)))->getStatusCode())->toBe(413)
        ->and($relay->whispers)->toBe(0)
        ->and(await(relayWhisper($ingress, $control))->getStatusCode())->toBe(202)
        ->and(relayWhisperChange($ingress, $control))->toBe(200);
});

it('keeps a signed whisper not-found result out of the live change handle cache', function () {
    [$owner, $ingress, $relay] = whisperRelayPair(intercept: function (array $request) {
        return resolve((new RelayEnvelope('test-secret-with-at-least-32-bytes'))->reply($request, [
            'status' => 404, 'body' => ['error' => 'connection_not_found'], 'retryAfter' => null,
        ]));
    });
    $control = whisperRelayControl($owner);
    expect(await(relayWhisper($ingress, $control))->getStatusCode())->toBe(404)
        ->and(relayWhisperChange($ingress, $control))->toBe(200)
        ->and(await(relayWhisper($ingress, $control))->getStatusCode())->toBe(404)
        ->and($relay->whispers)->toBe(2);
});

it('keeps Redis live changes working when all whisper relay slots are occupied', function () {
    [$owner, $ingress, $relay] = whisperRelayPair();
    $control = whisperRelayControl($owner);
    $pending = new ReflectionProperty(RedisSubscriptionRelay::class, 'pending');
    $count = new ReflectionProperty(RedisSubscriptionRelay::class, 'pendingWhispers');
    $pending->setValue($relay, array_fill(0, 1000, null));
    $count->setValue($relay, 1000);
    try {
        expect(relayWhisperChange($ingress, $control))->toBe(200);
    } finally {
        $pending->setValue($relay, []);
        $count->setValue($relay, 0);
    }
});

it('uses a dedicated whisper subscriber and reports its owner outage without losing live changes', function () {
    [$owner, $ingress, , $ownerRelay, $redis, $prefix] = whisperRelayPair();
    $control = whisperRelayControl($owner);
    [, $node] = explode('.', $control);
    $counts = await($redis->pubsub('NUMSUB', $prefix.':'.$node, $prefix.':'.$node.':whisper'));
    expect(array_map('intval', [$counts[1], $counts[3]]))->toBe([1, 1]);

    $whisperRelay = (new ReflectionProperty(RedisSubscriptionRelay::class, 'whisperRelay'))->getValue($ownerRelay);
    $whisperRelay->close();
    expect(await(relayWhisper($ingress, $control))->getStatusCode())->toBe(503)
        ->and(await(relayWhisper($owner, $control))->getStatusCode())->toBe(503)
        ->and(relayWhisperChange($ingress, $control))->toBe(200);
});

it('budgets owner whisper requests per sending node before authenticating them', function () {
    [$owner, $ingress, , , $redis, $prefix] = whisperRelayPair(ownerConfig: ['whisperSendsPerMinute' => 1]);
    $control = whisperRelayControl($owner);
    [, $node, $handle] = explode('.', $control);
    $secret = 'test-secret-with-at-least-32-bytes';
    $envelope = new RelayEnvelope($secret);
    $channel = $prefix.':'.$node.':whisper';
    $sender = str_repeat('a', 16);
    $request = [
        'type' => 'whisper', 'handle' => $handle,
        'body' => base64_encode('{"topic":"private-room","event":"client-typing","data":true}'),
    ];
    $publish = function (string $from, array $payload) use ($redis, $channel): PromiseInterface {
        return $redis->publish($channel, json_encode([
            'type' => 'request', 'id' => bin2hex(random_bytes(16)), 'from' => $from, 'payload' => $payload,
        ], JSON_THROW_ON_ERROR));
    };
    allowErrorReport();
    $changeControl = whisperRelayControl($owner);
    $errors = $owner->metrics()->value('murmur_errors_total');
    $invalid = $envelope->request($sender, $node, $request);
    $invalid['mac'] = str_repeat('0', 64);
    expect(await($publish($sender, $invalid)))->toBe(1);
    $flood = [];
    for ($i = 0; $i < 25; $i++) {
        $flood[] = $publish($sender, $invalid);
    }
    $flood[] = $publish($sender, $envelope->request($sender, $node, $request));
    expect(relayWhisperChange($ingress, $changeControl))->toBe(200);
    await(\React\Promise\all($flood));
    expect(await(relayWhisper($ingress, $control))->getStatusCode())->toBe(202)
        ->and($owner->metrics()->value('murmur_whispers_dropped_total', ['reason' => 'budget']))->toBe(26)
        ->and($owner->metrics()->value('murmur_relay_timeouts_total'))->toBe(0)
        ->and($owner->metrics()->value('murmur_errors_total'))->toBe($errors + 2);
});

it('isolates capped Redis whisper writers in both forwarding directions', function () {
    [$owner, $ingress, $ingressRelay, $ownerRelay] = whisperRelayPair();
    $control = whisperRelayControl($owner);
    expect(relayWhisperChange($ingress, $control))->toBe(200);
    $control = whisperRelayControl($owner);
    $commands = new ReflectionProperty(RedisSubscriptionRelay::class, 'commands');
    $publishing = new ReflectionProperty(RedisSubscriptionRelay::class, 'publishing');
    $lane = new ReflectionProperty(RedisSubscriptionRelay::class, 'whisperRelay');
    $changeClient = $commands->getValue($ingressRelay);
    try {
        $publishing->setValue($ingressRelay, 1000);
        $publishing->setValue($ownerRelay, 1000);
        expect(await(relayWhisper($ingress, $control))->getStatusCode())->toBe(202);
    } finally {
        $publishing->setValue($ingressRelay, 0);
        $publishing->setValue($ownerRelay, 0);
    }
    $publisher = $lane->getValue($ingressRelay);
    try {
        $publishing->setValue($publisher, 1000);
        expect(await(relayWhisper($ingress, $control))->getStatusCode())->toBe(404)
            ->and(relayWhisperChange($ingress, $control))->toBe(200)
            ->and($commands->getValue($ingressRelay))->toBe($changeClient);
    } finally {
        $publishing->setValue($publisher, 0);
    }
});

it('returns an authenticated owner 413 to the forwarded whisper caller', function () {
    [$owner, $ingress, $relay] = whisperRelayPair(ownerConfig: ['maxWhisperBytes' => 64]);
    expect(await(relayWhisper($ingress, whisperRelayControl($owner), str_repeat('x', 65)))->getStatusCode())->toBe(413)
        ->and($relay->verifiedWhisperReply['status'] ?? null)->toBe(413);
});

it('multiplexes whispers and changes through the registered custom relay listener', function () {
    [$redis, $key, $url] = redisStream();
    $ownerRelay = new InMemorySubscriptionRelay;
    $ingressRelay = new InMemorySubscriptionRelay(fn (string $node, array $request) => ($ownerRelay->handler)($request));
    $config = ['clientEvents' => true, 'relayPrefix' => $key, 'presence' => false];
    $owner = ServerHarness::start($config, new RedisEventLog($url, $key), relay: $ownerRelay);
    $ingress = ServerHarness::start($config, new RedisEventLog($url, $key), relay: $ingressRelay);
    $control = whisperRelayControl($owner);
    for ($i = 0; $i < 100; $i++) {
        if ((int) await($redis->pubsub('NUMSUB', $key.':whisper'))[1] === 2) {
            break;
        }
        delay(0.01);
    }

    expect(await(relayWhisper($ingress, $control))->getStatusCode())->toBe(202)
        ->and(relayWhisperChange($ingress, $control))->toBe(200)
        ->and($ingressRelay->sent[0][1]['type'])->toBe('whisper')
        ->and($ingressRelay->sent[1][1])->toHaveKey('rev')
        ->and((int) await($redis->pubsub('NUMSUB', $key.':'.$ownerRelay->node.':whisper'))[1])->toBe(0);
});

it('requires supervisor fan-out for replica client events with or without an application relay', function (bool $withRelay) {
    $relay = $withRelay ? Mockery::mock(SubscriptionRelay::class) : null;
    expect(fn () => ServerHarness::start(['clientEvents' => true], new ReplicaEventLog(10), relay: $relay))
        ->toThrow(InvalidArgumentException::class, 'replica client events require worker whisper fan-out');
})->with([false, true]);

it('returns 503 for channel relay failures and 404 for a missing worker', function (string $mode, int $status) {
    $secret = 'test-secret-with-at-least-32-bytes';
    $loop = new StreamSelectLoop;
    $input = new ThroughStream;
    $output = new ThroughStream;
    $relay = new ChannelSubscriptionRelay(new Channel($input, $output), $loop);
    $config = new ServerConfig($secret, relayTimeoutSeconds: 0.25, clientEvents: true);
    $hub = new Hub;
    $registry = new SubscriptionRegistry($config, $hub, $loop);
    $metrics = new Metrics;
    $handler = new WhisperHandler($config, $registry, $hub, fn () => true, $metrics, $loop, $relay, null);
    $node = str_repeat('a', 16);
    $credential = ControlCredential::issue($secret, $node, str_repeat('b', 32));
    if ($mode !== 'unhealthy') {
        $relay->listen($registry->node, fn () => []);
        $output->on('data', function (string $frame) use ($relay, $mode): void {
            if ($mode === 'timeout') {
                return;
            }

            $sent = json_decode($frame, true, flags: JSON_THROW_ON_ERROR);
            $relay->receive(['type' => 'relay_result', 'request' => $sent['request'], 'node' => $sent['node'],
                'body' => null, 'busy' => $mode === 'busy']);
        });
    }

    $response = $handler(new ServerRequest('POST', 'http://localhost/sse/whisper',
        ['Authorization' => 'Bearer '.$credential], '{"topic":"private-room","event":"client-typing","data":true}'));
    $loop->run();
    expect(($response instanceof PromiseInterface ? await($response) : $response)->getStatusCode())->toBe($status)
        ->and($metrics->value('murmur_relay_timeouts_total'))->toBe($mode === 'timeout' ? 1 : 0);
})->with([['unhealthy', 503], ['busy', 503], ['missing', 404], ['timeout', 503]]);
