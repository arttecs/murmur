<?php

use Arttecs\Murmur\Server\Auth\ControlCredential;
use Arttecs\Murmur\Server\Auth\TokenIssuer;
use Arttecs\Murmur\Server\Log\RedisEventLog;
use Arttecs\Murmur\Server\Relay\RedisSubscriptionRelay;
use Arttecs\Murmur\Tests\Support\LifecycleReplayLog;
use Arttecs\Murmur\Tests\Support\ServerHarness;
use Arttecs\Murmur\Tests\Support\SseReader;
use Clue\React\Redis\Client;
use React\Http\Browser;

use function React\Async\await;
use function React\Async\delay;
use function React\Promise\reject;
use function React\Promise\resolve;

it('keeps the whisper route disabled by default', function () {
    $h = ServerHarness::start();
    $response = await((new Browser)->withRejectErrorResponse(false)->post($h->url('/sse/whisper')));

    expect($response->getStatusCode())->toBe(404)
        ->and((string) $response->getBody())->toBe('')
        ->and($h->metrics()->value('murmur_whispers_total', ['status' => '404']))->toBeNull();

    $preflight = await((new Browser)->withRejectErrorResponse(false)->request('OPTIONS', $h->url('/sse/whisper')));
    expect($preflight->getStatusCode())->toBe(404)
        ->and($preflight->hasHeader('X-Murmur-Protocol'))->toBeFalse()
        ->and($response->hasHeader('X-Murmur-Protocol'))->toBeFalse();

    $reader = SseReader::open($h->url('/sse?topics=news'));
    $reader->start(onConnected: function (array $frame): void {
        expect(json_decode($frame['data'], true)['capabilities'])->not->toContain('whisper');
    });
});

it('requires a control credential when whispers are enabled', function () {
    $h = ServerHarness::start(['clientEvents' => true]);
    $response = await((new Browser)->withRejectErrorResponse(false)->post($h->url('/sse/whisper')));

    expect($response->getStatusCode())->toBe(401)
        ->and($response->getHeaderLine('WWW-Authenticate'))->toBe('Bearer');
});

it('keeps publisher data inside the server envelope', function (array $destination) {
    $h = ServerHarness::start();
    $reader = SseReader::open($h->url('/sse?topics=news'));
    $reader->start();
    $data = ['whisper' => true, 'member' => 'publisher'];
    $response = $h->rawPublish(json_encode($destination + ['event' => 'client-typing', 'data' => $data], JSON_THROW_ON_ERROR));

    expect($response->getStatusCode())->toBe(202)
        ->and(json_decode($reader->next()['data'], true, flags: JSON_THROW_ON_ERROR))->toBe(['topic' => 'news', 'data' => $data]);
})->with([
    'single' => [['topic' => 'news']],
    'batch' => [['topics' => ['news', 'updates']]],
]);

it('dispatches whispers only to other streams even with the same connection ID', function () {
    $h = ServerHarness::start(['clientEvents' => true]);
    $topic = 'private-room';
    $url = $h->url('/sse?topics='.$topic.'&connection='.str_repeat('a', 32).'&token='.rawurlencode($h->token([$topic])));
    $sender = SseReader::open($url);
    $control = null;
    $sender->start(onConnected: function (array $frame) use (&$control): void {
        $announcement = json_decode($frame['data'], true, flags: JSON_THROW_ON_ERROR);
        expect($announcement['capabilities'])->toContain('whisper');
        $control = $announcement['control'];
    });
    $receiver = SseReader::open($url);
    $receiver->start();
    $first = $h->publish($topic, 'before-whisper');
    $cursor = json_decode((string) $first->getBody(), true)['id'];
    expect($sender->next()['event'])->toBe('before-whisper')
        ->and($receiver->next()['event'])->toBe('before-whisper');
    $before = $h->log->position();
    $response = await((new Browser)->withRejectErrorResponse(false)->post($h->url('/sse/whisper'), [
        'Authorization' => 'Bearer '.$control,
        'Content-Type' => 'application/json',
    ], '{"topic":"private-room","event":"client-typing","data":{"name":"Alice"}}'));

    expect($response->getStatusCode())->toBe(202)
        ->and((string) $response->getBody())->toBe('');
    $whisper = $receiver->next();
    expect($whisper['event'])->toBe('client-typing')
        ->and($whisper['id'])->toBeNull()
        ->and(json_decode($whisper['data'], true, flags: JSON_THROW_ON_ERROR))->toBe([
            'topic' => $topic, 'data' => ['name' => 'Alice'], 'whisper' => true,
        ])
        ->and($h->log->position())->toEqual($before);

    $h->publish($topic, 'sentinel');
    expect($sender->next()['event'])->toBe('sentinel');
    $reconnected = SseReader::open($url, ['Last-Event-ID' => $cursor]);
    $reconnected->start(replaying: true);
    expect($reconnected->next()['event'])->toBe('sentinel');
    $reconnected->attached();
});

it('rejects forbidden or malformed whispers', function (string $body, int $status, ?string $error) {
    $h = ServerHarness::start(['clientEvents' => true, 'maxWhisperBytes' => 128]);
    $topic = 'private-room';
    $reader = SseReader::open($h->url('/sse?topics='.$topic.',news&token='.rawurlencode($h->token([$topic]))));
    $control = null;
    $reader->start(onConnected: function (array $frame) use (&$control): void {
        $control = json_decode($frame['data'], true, flags: JSON_THROW_ON_ERROR)['control'];
    });
    $response = await((new Browser)->withRejectErrorResponse(false)->post($h->url('/sse/whisper'), [
        'Authorization' => 'Bearer '.$control,
    ], $body));

    expect($response->getStatusCode())->toBe($status);
    if ($error !== null) {
        expect(json_decode((string) $response->getBody(), true))->toBe(['error' => $error]);
    }
})->with([
    'public' => ['{"topic":"news","event":"client-typing","data":null}', 403, 'forbidden_topic'],
    'not held' => ['{"topic":"private-other","event":"client-typing","data":null}', 403, 'forbidden_topic'],
    'malformed' => ['x', 400, null],
    'missing data' => ['{"topic":"private-room","event":"client-typing"}', 400, null],
    'empty suffix' => ['{"topic":"private-room","event":"client-","data":null}', 400, null],
    'missing prefix' => ['{"topic":"private-room","event":"typing","data":null}', 400, null],
    'reserved name' => ['{"topic":"private-room","event":"murmur.attached","data":null}', 400, null],
    'newline' => ['{"topic":"private-room","event":"client-typing\n","data":null}', 400, null],
    'oversized' => [str_repeat('x', 129), 413, null],
]);

it('enforces stream and owner budgets with retry guidance', function (array $limits, bool $budget) {
    $h = ServerHarness::start($limits + ['clientEvents' => true]);
    $topic = 'private-room';
    $reader = SseReader::open($h->url('/sse?topics='.$topic.'&token='.rawurlencode($h->token([$topic]))));
    $control = null;
    $reader->start(onConnected: function (array $frame) use (&$control): void {
        $control = json_decode($frame['data'], true, flags: JSON_THROW_ON_ERROR)['control'];
    });
    $send = fn () => await((new Browser)->withRejectErrorResponse(false)->post($h->url('/sse/whisper'), [
        'Authorization' => 'Bearer '.$control,
    ], '{"topic":"private-room","event":"client-typing","data":null}'));

    expect($send()->getStatusCode())->toBe(202);
    $response = $send();
    expect($response->getStatusCode())->toBe(429)
        ->and((int) $response->getHeaderLine('Retry-After'))->toBeGreaterThan(0)
        ->and($h->metrics()->value('murmur_whispers_dropped_total', ['reason' => 'budget']))->toBe($budget ? 1 : null);
})->with([
    'stream' => [['whispersPerMinute' => 1], false],
    'owner' => [['whisperSendsPerMinute' => 1], true],
]);

it('refuses to enable whispers without live subscriptions', function () {
    expect(fn () => ServerHarness::start(['clientEvents' => true, 'liveSubscriptions' => false]))
        ->toThrow(InvalidArgumentException::class, 'MURMUR_CLIENT_EVENTS requires MURMUR_LIVE_SUBSCRIPTIONS');
});

it('routes a whisper through Redis from both the owner and another node', function () {
    [$client, $key, $url] = redisStream();
    $ownerRelay = new RedisSubscriptionRelay($url, $key);
    $receiverRelay = new RedisSubscriptionRelay($url, $key);
    $config = ['clientEvents' => true, 'presence' => false, 'relayPrefix' => $key];
    $owner = ServerHarness::start($config, new RedisEventLog($url, $key), relay: $ownerRelay);
    $other = ServerHarness::start($config, new RedisEventLog($url, $key), relay: $receiverRelay);
    $topic = 'presence-room';
    $token = static fn (string $id): string => (new TokenIssuer('test-secret-with-at-least-32-bytes'))->issue([$topic], 60, member: ['id' => $id]);
    $sender = SseReader::open($owner->url('/sse?topics='.$topic.'&token='.rawurlencode($token('alice'))));
    $sender->next();
    $control = json_decode($sender->next()['data'], true)['control'];
    $sender->attached();
    $receiver = SseReader::open($other->url('/sse?topics='.$topic.'&token='.rawurlencode($token('bob'))));
    $receiver->start();

    for ($attempt = 0; $attempt < 100; $attempt++) {
        $subscribers = await($client->pubsub('NUMSUB', $key.':whisper'));
        if ((int) $subscribers[1] === 2 && $ownerRelay->healthy() && $receiverRelay->healthy()) {
            break;
        }
        delay(0.01);
    }
    expect((int) $subscribers[1])->toBe(2);
    $send = fn (ServerHarness $h) => await((new Browser)->withRejectErrorResponse(false)->post($h->url('/sse/whisper'), [
        'Authorization' => 'Bearer '.$control,
    ], '{"topic":"presence-room","event":"client-typing","data":[],"member":"forged"}'));

    foreach ([$owner, $other] as $ingress) {
        expect($send($ingress)->getStatusCode())->toBe(202);
        $frame = $receiver->next();
        expect($frame['id'])->toBeNull()
            ->and(json_decode($frame['data'], true))->toBe(['topic' => $topic, 'data' => [], 'whisper' => true, 'member' => 'alice']);
    }
    expect(await($client->xlen($key)))->toBe(0);

    await($client->publish($key.':whisper', $topic."\n".str_repeat('0', 64).'.["forged"]'));
    $invalid = '["malformed"]';
    $mac = hash_hmac('sha256', 'murmur-whisper-v1', 'test-secret-with-at-least-32-bytes', true);
    await($client->publish($key.':whisper', $topic."\n".hash_hmac('sha256', $invalid, $mac).'.'.$invalid));
    $sentinel = xadd($key, $topic, 'sentinel');
    expect($sender->next())->toMatchArray(['id' => $sentinel, 'event' => 'sentinel']);
    expect($receiver->next())->toMatchArray(['id' => $sentinel, 'event' => 'sentinel']);
    expect($other->metrics()->value('murmur_whispers_dropped_total', ['reason' => 'unauthenticated']))->toBe(2);
});

it('returns connection not found for a closed stream', function () {
    $h = ServerHarness::start(['clientEvents' => true]);
    $topic = 'private-room';
    $reader = SseReader::open($h->url('/sse?topics='.$topic.'&token='.rawurlencode($h->token([$topic]))));
    $reader->next();
    $control = json_decode($reader->next()['data'], true)['control'];
    $reader->attached();
    $reader->close();
    [, $node] = explode('.', $control);
    $credential = ControlCredential::issue('test-secret-with-at-least-32-bytes', $node, str_repeat('0', 32));
    $response = await((new Browser)->withRejectErrorResponse(false)->post($h->url('/sse/whisper'), [
        'Authorization' => 'Bearer '.$credential,
    ], '{"topic":"private-room","event":"client-typing","data":null}'));

    expect($response->getStatusCode())->toBe(404)
        ->and(json_decode((string) $response->getBody(), true))->toBe(['error' => 'connection_not_found']);
});

it('refuses a whisper when fan-out is known unavailable and continues delivering Redis events', function () {
    [, $key, $url] = redisStream();
    $h = ServerHarness::start(['clientEvents' => true, 'relayPrefix' => $key], new RedisEventLog($url, $key));
    $topic = 'private-room';
    $reader = SseReader::open($h->url('/sse?topics='.$topic.'&token='.rawurlencode($h->token([$topic]))));
    $reader->next();
    $control = json_decode($reader->next()['data'], true)['control'];
    $reader->attached();
    $server = (new ReflectionProperty($h, 'server'))->getValue($h);
    (new ReflectionProperty($server, 'whisperFanout'))->getValue($server)->close();

    $response = await((new Browser)->withRejectErrorResponse(false)->post($h->url('/sse/whisper'), [
        'Authorization' => 'Bearer '.$control,
    ], '{"topic":"private-room","event":"client-typing","data":null}'));

    expect($response->getStatusCode())->toBe(503);
    $sentinel = xadd($key, $topic, 'sentinel');
    expect($reader->next())->toMatchArray(['id' => $sentinel, 'event' => 'sentinel']);
});

it('refuses whispers before attachment completes', function () {
    $h = ServerHarness::start(['clientEvents' => true], new LifecycleReplayLog('slow_consumer'));
    $reader = SseReader::open($h->url('/sse?topics=news'), ['Last-Event-ID' => '1-0']);
    $reader->next();
    $control = json_decode($reader->next()['data'], true)['control'];
    $response = await((new Browser)->withRejectErrorResponse(false)->post($h->url('/sse/whisper'), [
        'Authorization' => 'Bearer '.$control,
    ], '{"topic":"news","event":"client-typing","data":null}'));

    expect($response->getStatusCode())->toBe(409)
        ->and(json_decode((string) $response->getBody(), true))->toBe(['error' => 'not_attached']);
});

it('applies CORS to whisper preflights and posts', function () {
    $h = ServerHarness::start(['clientEvents' => true, 'allowedOrigins' => ['https://app.test']]);
    $browser = (new Browser)->withRejectErrorResponse(false);
    $url = $h->url('/sse/whisper');

    expect(await($browser->request('OPTIONS', $url, ['Origin' => 'https://app.test']))->getStatusCode())->toBe(204);
    $response = await($browser->post($url, ['Origin' => 'https://not-listed.test']));
    expect($response->getStatusCode())->toBe(403)
        ->and(json_decode((string) $response->getBody(), true))->toBe(['error' => 'origin_not_allowed']);
});

it('checks topic membership after a live subscription change', function () {
    $h = ServerHarness::start(['clientEvents' => true]);
    $topic = 'private-room';
    $reader = SseReader::open($h->url('/sse?topics='.$topic.'&token='.rawurlencode($h->token([$topic]))));
    $reader->next();
    $control = json_decode($reader->next()['data'], true)['control'];
    $reader->attached();
    $browser = (new Browser)->withRejectErrorResponse(false);
    $headers = ['Authorization' => 'Bearer '.$control];
    $send = fn () => await($browser->post($h->url('/sse/whisper'), $headers, '{"topic":"private-room","event":"client-typing","data":null}'));

    expect($send()->getStatusCode())->toBe(202)
        ->and(await($browser->post($h->url('/sse/subscriptions'), $headers, '{"rev":1,"topics":["news"]}'))->getStatusCode())->toBe(200)
        ->and($send()->getStatusCode())->toBe(403)
        ->and(await($browser->post($h->url('/sse/subscriptions'), $headers, '{"rev":2,"topics":["news","private-room"]}'))->getStatusCode())->toBe(200)
        ->and($send()->getStatusCode())->toBe(202);
});

it('validates whisper limits before starting', function (array $overrides, string $setting) {
    expect(fn () => ServerHarness::start($overrides + ['clientEvents' => true]))
        ->toThrow(InvalidArgumentException::class, $setting);
})->with([
    'body minimum' => [['maxWhisperBytes' => 63], 'MURMUR_MAX_WHISPER_BYTES'],
    'body maximum' => [['maxWhisperBytes' => 65537], 'MURMUR_MAX_WHISPER_BYTES'],
    'stream rate' => [['whispersPerMinute' => 0], 'MURMUR_WHISPERS_PER_MINUTE'],
    'node rate' => [['whisperSendsPerMinute' => 0], 'MURMUR_WHISPER_SENDS_PER_MINUTE'],
]);

it('counts a failed Redis publish after accepting the whisper', function (bool $zeroSubscribers) {
    allowErrorReport();
    [$client, $key, $url] = redisStream();
    $h = ServerHarness::start(['clientEvents' => true, 'relayPrefix' => $key], new RedisEventLog($url, $key));
    $topic = 'private-room';
    $reader = SseReader::open($h->url('/sse?topics='.$topic.'&token='.rawurlencode($h->token([$topic]))));
    $reader->next();
    $control = json_decode($reader->next()['data'], true)['control'];
    $reader->attached();
    for ($attempt = 0; $attempt < 100; $attempt++) {
        if ((int) await($client->pubsub('NUMSUB', $key.':whisper'))[1] === 1) {
            break;
        }
        delay(0.01);
    }

    $server = (new ReflectionProperty($h, 'server'))->getValue($h);
    $fanout = (new ReflectionProperty($server, 'whisperFanout'))->getValue($server);
    $commands = Mockery::mock(Client::class);
    $commands->shouldReceive('publish')->once()->andReturnUsing(fn () => $zeroSubscribers ? resolve(0) : reject(new RuntimeException('Test Redis publish rejection')));
    $commands->shouldReceive('close')->once();
    (new ReflectionProperty($fanout, 'commands'))->setValue($fanout, $commands);
    $response = await((new Browser)->withRejectErrorResponse(false)->post($h->url('/sse/whisper'), [
        'Authorization' => 'Bearer '.$control,
    ], '{"topic":"private-room","event":"client-typing","data":true}'));

    expect($response->getStatusCode())->toBe(202)
        ->and($h->metrics()->value('murmur_whispers_dropped_total', ['reason' => 'publish']))->toBe(1);
})->with(['publish rejection' => [false], 'zero subscribers' => [true]]);
