<?php

use Arttecs\Murmur\Exceptions\InvalidToken;
use Arttecs\Murmur\Server\Auth\Grant;
use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\LifecycleRecorder;
use Arttecs\Murmur\Server\Log\MemoryEventLog;
use Arttecs\Murmur\Tests\Support\CallbackSubscriptionAuthorizer;
use Arttecs\Murmur\Tests\Support\LifecycleReplayLog;
use Arttecs\Murmur\Tests\Support\ServerHarness;
use Arttecs\Murmur\Tests\Support\SseReader;
use React\Http\Browser;
use React\Promise\Deferred;

use function React\Async\await;
use function React\Promise\resolve;

it('applies a declarative change and exposes the retry delay across origins', function () {
    $calls = 0;
    $authorizer = new CallbackSubscriptionAuthorizer(function () use (&$calls) {
        $calls++;

        return resolve(new Grant([], PHP_INT_MAX));
    });
    $h = ServerHarness::start([
        'allowedOrigins' => ['https://app.test'],
        'subscriptionChangesPerMinute' => 1,
    ], authorizer: $authorizer);
    $reader = SseReader::open($h->url('/sse?topics=news'));
    $reader->next();
    $connected = json_decode($reader->next()['data'], true);
    $reader->attached();

    expect($connected['control'])->toMatch('/\Av1\.[0-9a-f]{16}\.[0-9a-f]{32}\.[A-Za-z0-9_-]{43}\z/');

    $browser = (new Browser)->withRejectErrorResponse(false);
    $headers = [
        'Origin' => 'https://app.test',
        'Authorization' => 'Bearer '.$connected['control'],
        'Content-Type' => 'application/json',
    ];
    $url = $h->url('/sse/subscriptions');
    $response = await($browser->post($url, $headers, '{"rev":1,"topics":["sports","private-orders"]}'));

    expect($response->getStatusCode())->toBe(200)
        ->and($response->getHeaderLine('Access-Control-Allow-Origin'))->toBe('https://app.test')
        ->and(json_decode((string) $response->getBody(), true))->toBe([
            'rev' => 1,
            'topics' => ['sports'],
            'denied' => ['private-orders'],
            'expires_at' => null,
            'position' => null,
        ]);

    $response = await($browser->post($url, $headers, '{"rev":2,"topics":["news"]}'));

    expect($response->getStatusCode())->toBe(429)
        ->and((int) $response->getHeaderLine('Retry-After'))->toBeGreaterThan(0)
        ->and($response->getHeaderLine('Access-Control-Expose-Headers'))->toContain('Retry-After')
        ->and($calls)->toBe(2);

    expect(fn () => $reader->nextRaw(0.05))->toThrow(RuntimeException::class, 'Timed out waiting for an SSE frame.');
});

it('cancels pending authorization when the subscription change socket disconnects', function () {
    $started = new Deferred;
    $cancelled = new Deferred;
    $pending = new Deferred(function () use ($cancelled): never {
        $cancelled->resolve(null);

        throw new RuntimeException('Authorization was cancelled.');
    });
    $authorizer = new CallbackSubscriptionAuthorizer(function ($token) use ($started, $pending) {
        if ($token === null) {
            return resolve(new Grant([], PHP_INT_MAX));
        }

        $started->resolve(null);

        return $pending->promise();
    });
    $h = ServerHarness::start(authorizer: $authorizer);
    $reader = SseReader::open($h->url('/sse?topics=news'));
    $reader->next();
    $control = json_decode($reader->next()['data'], true)['control'];
    $reader->attached();
    $client = $h->connect();
    $body = '{"rev":1,"topics":["private-news"],"tokens":["pending"]}';

    try {
        $client->write("POST /sse/subscriptions HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer $control\r\nContent-Length: ".strlen($body)."\r\n\r\n".$body);
        await(\React\Promise\Timer\timeout($started->promise(), 1.0));
        $client->close();
        await(\React\Promise\Timer\timeout($cancelled->promise(), 1.0));

        expect($h->metrics()->value('murmur_connections'))->toBe(1)
            ->and($h->metrics()->value('murmur_subscription_changes_total', ['status' => '503']))->toBeNull();
    } finally {
        $client->close();
    }
});

it('writes the attach position and delivers only events published after a live join', function () {
    $log = new MemoryEventLog;
    $h = ServerHarness::start(log: $log);
    $reader = SseReader::open($h->url('/sse?topics=news'));
    $reader->next();
    $control = json_decode($reader->next()['data'], true)['control'];
    $reader->attached();
    $prior = $log->append(new Event('sports', 'prior'));

    $browser = (new Browser)->withRejectErrorResponse(false);
    $headers = ['Authorization' => 'Bearer '.$control];
    $url = $h->url('/sse/subscriptions');
    $response = await($browser->post($url, $headers, '{"rev":1,"topics":["news","sports"]}'));
    expect($response->getStatusCode())->toBe(200)
        ->and(json_decode((string) $response->getBody(), true)['position'])->toBe((string) $prior->id)
        ->and($reader->next())->toMatchArray(['event' => 'murmur.heartbeat', 'id' => (string) $prior->id]);

    $log->append(new Event('sports', 'joined'));
    expect($reader->next()['event'])->toBe('joined');

    $response = await($browser->post($url, $headers, '{"rev":2,"topics":["news"]}'));
    expect($response->getStatusCode())->toBe(200)
        ->and($reader->next()['event'])->toBe('murmur.heartbeat');

    $log->append(new Event('sports', 'left'));
    $log->append(new Event('news', 'stayed'));
    expect($reader->next()['event'])->toBe('stayed');
});

it('rejects invalid subscription change requests with CORS headers', function (int $status, ?string $credential, string $body) {
    $h = ServerHarness::start([
        'allowedOrigins' => ['https://app.test'],
        'maxSubscriptionBytes' => 64,
        'maxTopicsPerConnection' => 2,
    ]);
    $reader = SseReader::open($h->url('/sse?topics=news'));
    $reader->next();
    $control = json_decode($reader->next()['data'], true)['control'];
    $reader->attached();

    $headers = ['Origin' => 'https://app.test'];
    if ($credential !== null) {
        $headers['Authorization'] = 'Bearer '.match ($credential) {
            'valid' => $control,
            'forged' => substr($control, 0, -1).($control[-1] === 'A' ? 'B' : 'A'),
            default => $credential,
        };
    }

    $response = await((new Browser)->withRejectErrorResponse(false)->post($h->url('/sse/subscriptions'), $headers, $body));
    expect($response->getStatusCode())->toBe($status)
        ->and($response->getHeaderLine('Access-Control-Allow-Origin'))->toBe('https://app.test')
        ->and($response->getHeaderLine('WWW-Authenticate'))->toBe($status === 401 ? 'Bearer' : '');
})->with([
    'missing credential' => [401, null, '{}'],
    'malformed credential' => [401, 'bad', '{}'],
    'forged credential' => [401, 'forged', '{}'],
    'oversized body' => [413, 'valid', str_repeat(' ', 65)],
    'unsafe revision' => [400, 'valid', '{"rev":9007199254740992,"topics":["news"]}'],
    'unrelated fields' => [200, 'valid', '{"rev":9007199254740991,"topics":["news"],"connection":{}}'],
    'zero revision' => [400, 'valid', '{"rev":0,"topics":["news"]}'],
    'fractional revision' => [400, 'valid', '{"rev":1.5,"topics":["news"]}'],
    'empty topics' => [400, 'valid', '{"rev":1,"topics":[]}'],
    'invalid topic' => [400, 'valid', '{"rev":1,"topics":["bad name"]}'],
    'too many topics' => [400, 'valid', '{"rev":1,"topics":["a","b","c"]}'],
    'too many tokens' => [400, 'valid', '{"rev":1,"topics":["a"],"tokens":["a","b","c"]}'],
    'only denied' => [422, 'valid', '{"rev":1,"topics":["private-news"]}'],
    'invalid token' => [422, 'valid', '{"rev":1,"topics":["private-news"],"tokens":["bad"]}'],
]);

it('authorizes distinct tokens against the full set and tokenless changes against public topics', function () {
    $calls = [];
    $expires = time() + 60;
    $authorizer = new CallbackSubscriptionAuthorizer(function (?string $token, array $topics) use (&$calls, $expires) {
        $calls[] = [$token, $topics];

        if (in_array('blocked', $topics, true)) {
            throw new InvalidToken;
        }

        return resolve(new Grant($token === null ? [] : ['private-news'], $expires));
    });
    $h = ServerHarness::start(authorizer: $authorizer);
    $reader = SseReader::open($h->url('/sse?topics=news'));
    $reader->next();
    $control = json_decode($reader->next()['data'], true)['control'];
    $reader->attached();
    $calls = [];

    $browser = (new Browser)->withRejectErrorResponse(false);
    $headers = ['Authorization' => 'Bearer '.$control];
    $url = $h->url('/sse/subscriptions');
    $response = await($browser->post($url, $headers, '{"rev":1,"topics":["news","private-news"],"tokens":["a","a","b"]}'));
    expect($response->getStatusCode())->toBe(200)
        ->and(json_decode((string) $response->getBody(), true)['expires_at'])->toBe($expires);

    $response = await($browser->post($url, $headers, '{"rev":2,"topics":["sports","private-news"]}'));
    expect($response->getStatusCode())->toBe(200)
        ->and(json_decode((string) $response->getBody(), true)['topics'])->toBe(['sports', 'private-news']);

    expect(await($browser->post($url, $headers, '{"rev":3,"topics":["private-news"]}'))->getStatusCode())->toBe(200)
        ->and(await($browser->post($url, $headers, '{"rev":4,"topics":["blocked"]}'))->getStatusCode())->toBe(422)
        ->and($calls)->toBe([
            ['a', ['news', 'private-news']],
            ['b', ['news', 'private-news']],
            [null, ['sports']],
            [null, ['blocked']],
        ]);

    $stale = await($browser->post($url, $headers, '{"rev":3,"topics":["sports"]}'));
    expect(json_decode((string) $stale->getBody(), true))->toBe([
        'error' => 'stale_revision', 'rev' => 3, 'topics' => ['private-news'],
    ])->and(await($browser->post($url, $headers, '{"rev":4,"topics":["sports"]}'))->getStatusCode())->toBe(200);
});

it('omits the control credential when live subscription changes are disabled', function () {
    $h = ServerHarness::start(['liveSubscriptions' => false]);
    $reader = SseReader::open($h->url('/sse?topics=news'));
    $reader->next();
    expect(json_decode($reader->next()['data'], true))->not->toHaveKey('control');
});

it('reschedules private expiry after a grant renewal', function () {
    $first = time() + 2;
    $second = $first + 2;
    $authorizer = new CallbackSubscriptionAuthorizer(fn (string $token) => resolve(
        new Grant(['private-news'], $token === 'original' ? $first : $second)
    ));
    $h = ServerHarness::start(['heartbeatSeconds' => 0.1], authorizer: $authorizer);
    $reader = SseReader::open($h->url('/sse?topics=private-news&token=original'));
    $reader->next();
    $control = json_decode($reader->next()['data'], true)['control'];
    $reader->attached();
    $response = await((new Browser)->post(
        $h->url('/sse/subscriptions'),
        ['Authorization' => 'Bearer '.$control],
        '{"rev":1,"topics":["private-news"],"tokens":["renewal"]}',
    ));

    expect(json_decode((string) $response->getBody(), true)['expires_at'])->toBe($second);

    \React\Async\delay(max(0, $first - microtime(true)) + 0.05);

    expect($h->metrics()->value('murmur_connections'))->toBe(1);
});

it('reports stale revisions and rejects credentials for absent streams or other nodes', function () {
    $calls = 0;
    $authorizer = new CallbackSubscriptionAuthorizer(function () use (&$calls) {
        $calls++;

        return resolve(new Grant([], PHP_INT_MAX));
    });
    $secret = str_repeat('x', 32);
    $h = ServerHarness::start(['secret' => $secret], authorizer: $authorizer);
    $other = ServerHarness::start(['secret' => $secret]);
    $reader = SseReader::open($h->url('/sse?topics=news'));
    $reader->next();
    $control = json_decode($reader->next()['data'], true)['control'];
    $reader->attached();
    $browser = (new Browser)->withRejectErrorResponse(false);
    $headers = ['Authorization' => 'Bearer '.$control];
    $path = '/sse/subscriptions';
    $body = '{"rev":2,"topics":["sports"]}';

    expect(await($browser->post($h->url($path), $headers, $body))->getStatusCode())->toBe(200);
    foreach ([1, 2] as $rev) {
        $response = await($browser->post($h->url($path), $headers, json_encode(['rev' => $rev, 'topics' => ['news']])));
        expect($response->getStatusCode())->toBe(409)
            ->and(json_decode((string) $response->getBody(), true))->toBe([
                'error' => 'stale_revision', 'rev' => 2, 'topics' => ['sports'],
            ]);
    }

    $response = await($browser->post($other->url($path), $headers, $body));
    expect($response->getStatusCode())->toBe(404)
        ->and((string) $response->getBody())->toBe('{"error":"connection_not_found"}');

    $response = await($browser->post($h->url($path), $headers + ['Origin' => 'https://unlisted.test'], $body));
    expect($response->getStatusCode())->toBe(403)
        ->and((string) $response->getBody())->toBe('{"error":"origin_not_allowed"}');

    expect($calls)->toBe(2);

    $reader->close();
    $h->pollHealth(0);
    $calls = 0;
    $response = await($browser->post($h->url($path), $headers, $body));
    expect($response->getStatusCode())->toBe(404)
        ->and((string) $response->getBody())->toBe('{"error":"connection_not_found"}')
        ->and($calls)->toBe(0);
});

it('reports not attached while the stream is still replaying', function () {
    $calls = [];
    $authorizer = new CallbackSubscriptionAuthorizer(function ($token, $topics) use (&$calls) {
        $calls[] = $topics;

        return resolve(new Grant([], PHP_INT_MAX));
    });
    $h = ServerHarness::start(log: new LifecycleReplayLog('slow_consumer'), authorizer: $authorizer);
    $reader = SseReader::open($h->url('/sse?topics=news'), ['Last-Event-ID' => '1-0']);
    $reader->next();
    $control = json_decode($reader->next()['data'], true)['control'];

    $response = await((new Browser)->withRejectErrorResponse(false)->post(
        $h->url('/sse/subscriptions'),
        ['Authorization' => 'Bearer '.$control],
        '{"rev":1,"topics":["sports"]}',
    ));

    expect($response->getStatusCode())->toBe(409)
        ->and((string) $response->getBody())->toBe('{"error":"not_attached"}')
        ->and($calls)->toBe([['news']]);
});

it('rejects a pending change if shutdown starts during authorization', function () {
    $started = new Deferred;
    $pending = new Deferred;
    $authorizer = new CallbackSubscriptionAuthorizer(function (?string $token) use ($pending, $started) {
        if ($token === null) {
            return resolve(new Grant([], PHP_INT_MAX));
        }

        $started->resolve(null);

        return $pending->promise();
    });
    $h = ServerHarness::start(authorizer: $authorizer);
    $reader = SseReader::open($h->url('/sse?topics=news'));
    $reader->next();
    $control = json_decode($reader->next()['data'], true)['control'];
    $reader->attached();

    $request = (new Browser)->withRejectErrorResponse(false)->post(
        $h->url('/sse/subscriptions'),
        ['Authorization' => 'Bearer '.$control],
        '{"rev":1,"topics":["private-news"],"tokens":["pending"]}',
    );
    await(\React\Promise\Timer\timeout($started->promise(), 1.0));

    $h->shutdown(1.0);
    $pending->resolve(new Grant(['private-news'], time() + 60));

    expect(await($request)->getStatusCode())->toBe(503);
});

it('rechecks the revision after asynchronous authorization', function () {
    $started = new Deferred;
    $slow = new Deferred;
    $authorizer = new CallbackSubscriptionAuthorizer(function (?string $token) use ($started, $slow) {
        if ($token === 'slow') {
            $started->resolve(null);

            return $slow->promise();
        }

        return resolve(new Grant([], PHP_INT_MAX));
    });
    $h = ServerHarness::start(authorizer: $authorizer);
    $reader = SseReader::open($h->url('/sse?topics=news'));
    $reader->next();
    $control = json_decode($reader->next()['data'], true)['control'];
    $reader->attached();
    $browser = (new Browser)->withRejectErrorResponse(false);
    $headers = ['Authorization' => 'Bearer '.$control];
    $url = $h->url('/sse/subscriptions');

    $older = $browser->post($url, $headers, '{"rev":1,"topics":["news"],"tokens":["slow"]}');
    await(\React\Promise\Timer\timeout($started->promise(), 1.0));
    expect(await($browser->post($url, $headers, '{"rev":2,"topics":["sports"]}'))->getStatusCode())->toBe(200);

    $slow->resolve(new Grant([], PHP_INT_MAX));
    $response = await($older);
    expect($response->getStatusCode())->toBe(409)
        ->and(json_decode((string) $response->getBody(), true))->toBe([
            'error' => 'stale_revision', 'rev' => 2, 'topics' => ['sports'],
        ]);
});

it('applies live expiry when joining, shortening or leaving private coverage', function (string $change) {
    $early = time() + 2;
    $later = $early + 20;
    $authorizer = new CallbackSubscriptionAuthorizer(fn (?string $token) => resolve(match ($token) {
        'early' => new Grant(['private-early'], $early),
        'later' => new Grant(['private-later'], $later),
        'expired' => new Grant(['private-early'], time() - 1),
        default => new Grant([], PHP_INT_MAX),
    }));
    $lifecycle = new LifecycleRecorder(10);
    $h = ServerHarness::start(authorizer: $authorizer, lifecycle: $lifecycle);
    $query = match ($change) {
        'shorten' => 'private-later&token=later',
        'leave' => 'private-early&token=early',
        default => 'news',
    };
    $reader = SseReader::open($h->url('/sse?topics='.$query));
    $reader->next();
    $control = json_decode($reader->next()['data'], true)['control'];
    $reader->attached();
    $browser = (new Browser)->withRejectErrorResponse(false);
    $headers = ['Authorization' => 'Bearer '.$control];
    $url = $h->url('/sse/subscriptions');

    $expired = await($browser->post($url, $headers, '{"rev":1,"topics":["news","private-early"],"tokens":["expired"]}'));
    expect($expired->getStatusCode())->toBe(422)
        ->and((string) $expired->getBody())->toBe('{"error":"invalid_token"}');

    $body = $change === 'leave' ? '{"rev":1,"topics":["news"]}' : '{"rev":1,"topics":["private-early"],"tokens":["early"]}';
    $response = await($browser->post($url, $headers, $body));
    expect($response->getStatusCode())->toBe(200)
        ->and(json_decode((string) $response->getBody(), true)['expires_at'])->toBe($change === 'leave' ? null : $early);

    \React\Async\delay(max(0, $early - microtime(true)) + 0.05);
    $h->pollHealth($change === 'leave' ? 1 : 0);

    [$batch] = $lifecycle->batch('test', 10, 4096);
    $records = json_decode($batch, true)['records'];
    expect(array_column($records, 'reason'))->toBe($change === 'leave' ? [] : ['expired']);
})->with(['join', 'shorten', 'leave']);
