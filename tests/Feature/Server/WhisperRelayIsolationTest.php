<?php

use Arttecs\Murmur\Contracts\SubscriptionRelay;
use Arttecs\Murmur\Server\Log\RedisEventLog;
use Arttecs\Murmur\Server\Relay\RedisSubscriptionRelay;
use Arttecs\Murmur\Server\Relay\RelayEnvelope;
use Arttecs\Murmur\Tests\Support\ServerHarness;
use Arttecs\Murmur\Tests\Support\SseReader;
use React\Http\Browser;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;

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
        if ($ingressRelay->healthy() && $ownerRelay->healthy() && (int) await($client->pubsub('NUMSUB', $key.':whisper'))[1] >= 1) {
            break;
        }
        delay(0.01);
    }

    return [$owner, $ingress, $ingressRelay];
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
