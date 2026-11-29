<?php

use Arttecs\Murmur\Server\Auth\Grant;
use Arttecs\Murmur\Server\Auth\Member;
use Arttecs\Murmur\Server\Auth\TokenIssuer;
use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\Log\MemoryEventLog;
use Arttecs\Murmur\Server\Log\RedisEventLog;
use Arttecs\Murmur\Server\Presence\MemoryPresenceStore;
use Arttecs\Murmur\Server\Presence\PresenceSnapshot;
use Arttecs\Murmur\Server\Presence\RedisPresenceKeys;
use Arttecs\Murmur\Server\Presence\RedisPresenceStore;
use Arttecs\Murmur\Server\Relay\RedisSubscriptionRelay;
use Arttecs\Murmur\Server\Server;
use Arttecs\Murmur\Tests\Support\CallbackSubscriptionAuthorizer;
use Arttecs\Murmur\Tests\Support\InMemorySubscriptionRelay;
use Arttecs\Murmur\Tests\Support\ManualPresenceLoop;
use Arttecs\Murmur\Tests\Support\ServerHarness;
use Arttecs\Murmur\Tests\Support\SlowReplayLog;
use Arttecs\Murmur\Tests\Support\SseReader;
use Clue\React\Redis\Factory;
use React\EventLoop\Loop;
use React\Http\Browser;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;

use function React\Async\await;

it('sends a private snapshot after announcing a presence connection', function () {
    $h = ServerHarness::start();
    $issuer = new TokenIssuer('test-secret-with-at-least-32-bytes');
    $token = $issuer->issue(['presence-room'], 60, ['id' => '42', 'info' => 'Ada']);
    $stream = SseReader::open($h->url("/sse?topics=presence-room&token={$token}"));
    expect($stream->status())->toBe(200);
    $stream->start(onConnected: function (array $frame): void {
        expect(json_decode($frame['data'], true)['capabilities'])->toContain('presence');
    });

    do {
        $frame = $stream->next();
    } while ($frame['event'] === 'murmur.presence.joined');

    expect($frame['event'])->toBe('murmur.presence.members')->and($frame['id'])->toBeNull();
    $snapshot = json_decode($frame['data'], true);
    expect($snapshot['members'])->toBe([['id' => '42', 'info' => 'Ada']]);
    expect($snapshot['position'])->toBe((string) $h->log->position());
});

it('requires a signed member with presence enabled or disabled', function (bool $enabled, bool $member, ?int $expected) {
    $h = ServerHarness::start(['presence' => $enabled]);
    $issuer = new TokenIssuer('test-secret-with-at-least-32-bytes');
    $token = $expected === null ? '' : '&token='.$issuer->issue(['presence-room'], 60, $member ? ['id' => '42'] : null);
    expect(SseReader::open($h->url('/sse?topics=presence-room'.$token))->status())->toBe($expected ?? 401);
})->with([[true, false, null], [true, false, 403], [false, false, 403], [false, true, 200]]);

function presenceFrame(SseReader $reader, string $name): array
{
    do {
        $frame = $reader->next();
    } while ($frame['event'] !== 'murmur.presence.'.$name);

    return $frame;
}

function openPresence(ServerHarness $h, string $id): SseReader
{
    $token = (new TokenIssuer('test-secret-with-at-least-32-bytes'))->issue(['presence-room'], 60, ['id' => $id]);
    $reader = SseReader::open($h->url("/sse?topics=presence-room&token={$token}"));
    $reader->start();

    return $reader;
}

it('logs one join and leave for duplicate connections, and enforces the distinct member cap', function () {
    $h = ServerHarness::start(['presenceLeaveGraceSeconds' => 0, 'presenceMaxMembers' => 2]);
    $observer = openPresence($h, 'observer');
    $own = presenceFrame($observer, 'joined');
    $position = json_decode(presenceFrame($observer, 'members')['data'], true)['position'];
    expect($own['id'])->toBe($position);
    $first = openPresence($h, 'a');
    presenceFrame($first, 'members');
    $join = presenceFrame($observer, 'joined');
    expect(json_decode($join['data'], true)['data'])->toBe(['id' => 'a']);
    expect(EventId::tryParse($join['id'])->compare(EventId::tryParse($position)))->toBeGreaterThan(0);

    $second = openPresence($h, 'a');
    expect(json_decode(presenceFrame($second, 'members')['data'], true)['position'])->toBe($join['id']);

    $rejected = openPresence($h, 'b');
    expect(json_decode(presenceFrame($rejected, 'failed')['data'], true)['reason'])->toBe('full');
    expect($h->metrics()->value('murmur_presence_failures_total', ['reason' => 'full']))->toBe(1);
    expect($h->metrics()->value('murmur_presence_entries'))->toBe(3);

    $first->close();
    $second->close();
    $left = $observer->next();
    expect($left['event'])->toBe('murmur.presence.left');
    expect(json_decode($left['data'], true)['data'])->toBe(['id' => 'a']);
    expect($h->metrics()->value('murmur_presence_joins_total'))->toBe(3);
    expect($h->metrics()->value('murmur_presence_leaves_total'))->toBe(2);
});

it('lets a reconnect reuse membership during grace and logs the departure on expiry', function () {
    $loop = new ManualPresenceLoop(Loop::get(), 60.0);
    $h = ServerHarness::start(['presenceLeaveGraceSeconds' => 60], loop: $loop);
    $observer = openPresence($h, 'observer');
    presenceFrame($observer, 'joined');
    presenceFrame($observer, 'members');

    $first = openPresence($h, 'a');
    $position = json_decode(presenceFrame($first, 'members')['data'], true)['position'];
    expect(presenceFrame($observer, 'joined')['id'])->toBe($position);
    $first->close();

    $second = openPresence($h, 'a');
    expect(json_decode(presenceFrame($second, 'members')['data'], true)['position'])->toBe($position);
    $second->close();
    $h->pollHealth(1);
    expect($loop->pendingTimers())->toBe(2);
    $loop->fire();
    $loop->fire();

    $departure = $observer->next();
    expect($departure['event'])->toBe('murmur.presence.left')
        ->and(json_decode($departure['data'], true)['data'])->toBe(['id' => 'a']);
});

it('adds and removes presence through a live change and sends a snapshot only to that connection', function () {
    $h = ServerHarness::start(['presenceLeaveGraceSeconds' => 0]);
    $observer = openPresence($h, 'observer');
    presenceFrame($observer, 'joined');
    presenceFrame($observer, 'members');
    $reader = SseReader::open($h->url('/sse?topics=news'));
    $reader->next();
    $control = json_decode($reader->next()['data'], true)['control'];
    $reader->attached();
    $token = (new TokenIssuer('test-secret-with-at-least-32-bytes'))->issue(['presence-room'], 60, ['id' => 'live']);

    $change = fn (array $body) => \React\Async\await((new Browser)->post(
        $h->url('/sse/subscriptions'),
        ['Authorization' => 'Bearer '.$control],
        json_encode($body, JSON_THROW_ON_ERROR),
    ));

    $change(['rev' => 1, 'topics' => ['news', 'presence-room'], 'tokens' => [$token]]);
    $snapshot = json_decode(presenceFrame($reader, 'members')['data'], true);
    expect(array_column($snapshot['members'], 'id'))->toContain('live', 'observer');
    expect($observer->next()['event'])->toBe('murmur.presence.joined');

    $change(['rev' => 2, 'topics' => ['news']]);
    expect($observer->next()['event'])->toBe('murmur.presence.left');
});

it('removes an entry when its pending join resolves after the topic was dropped', function (bool $close) {
    $log = new MemoryEventLog;
    $ready = new Deferred;
    $store = new class($log, $ready) extends MemoryPresenceStore
    {
        public function __construct($log, private Deferred $ready)
        {
            parent::__construct($log, 100);
        }

        public function join(string $topic, string $entry, Member $member): PromiseInterface
        {
            return $member->id === 'pending'
                ? $this->ready->promise()->then(fn () => parent::join($topic, $entry, $member))
                : parent::join($topic, $entry, $member);
        }
    };
    $h = ServerHarness::start(['presenceLeaveGraceSeconds' => 0], $log, makePresenceStore: fn () => $store);
    $observer = openPresence($h, 'observer');
    presenceFrame($observer, 'joined');
    presenceFrame($observer, 'members');
    $token = (new TokenIssuer('test-secret-with-at-least-32-bytes'))->issue(['presence-room'], 60, ['id' => 'pending']);
    $pending = SseReader::open($h->url("/sse?topics=news,presence-room&token={$token}"));
    $pending->next();
    $control = json_decode($pending->next()['data'], true)['control'];
    $pending->attached();
    $h->publish('news', 'independent');
    expect($pending->next()['event'])->toBe('independent');

    if ($close) {
        $pending->close();
        $h->pollHealth(1);
    } else {
        $response = await((new Browser)->post(
            $h->url('/sse/subscriptions'),
            ['Authorization' => 'Bearer '.$control],
            '{"rev":1,"topics":["news"]}',
        ));
        expect($response->getStatusCode())->toBe(200);
    }

    $ready->resolve(null);

    expect($observer->next()['event'])->toBe('murmur.presence.joined')
        ->and($observer->next()['event'])->toBe('murmur.presence.left');
})->with(['closed stream' => [true], 'live change' => [false]]);

it('sends an unavailable frame and retries to a fresh snapshot', function () {
    $log = new MemoryEventLog;
    $store = new class($log, 100) extends MemoryPresenceStore
    {
        private bool $unavailable = true;

        public function join(string $topic, string $entry, Member $member): PromiseInterface
        {
            if ($this->unavailable) {
                $this->unavailable = false;

                return \React\Promise\reject(new RuntimeException('Presence temporarily unavailable.'));
            }

            return parent::join($topic, $entry, $member);
        }
    };
    $h = ServerHarness::start(log: $log, makePresenceStore: fn () => $store);
    $reader = openPresence($h, 'a');
    expect(json_decode(presenceFrame($reader, 'failed')['data'], true)['reason'])->toBe('unavailable');
    expect(json_decode(presenceFrame($reader, 'members')['data'], true)['members'])->toBe([['id' => 'a']]);
});

it('replays presence events before sending a fresh snapshot after reconnect', function () {
    $h = ServerHarness::start(['presenceLeaveGraceSeconds' => 0]);
    $first = openPresence($h, 'a');
    $cursor = json_decode(presenceFrame($first, 'members')['data'], true)['position'];
    $first->close();
    $h->pollHealth(0);

    $observer = openPresence($h, 'b');
    presenceFrame($observer, 'members');
    $token = (new TokenIssuer('test-secret-with-at-least-32-bytes'))->issue(['presence-room'], 60, ['id' => 'a']);
    $reconnected = SseReader::open($h->url("/sse?topics=presence-room&token={$token}&lastEventId={$cursor}"));
    $reconnected->start(replaying: true);
    expect($reconnected->next()['event'])->toBe('murmur.presence.left');
    expect($reconnected->next()['event'])->toBe('murmur.presence.joined');
    $reconnected->attached();
    expect(array_column(json_decode(presenceFrame($reconnected, 'members')['data'], true)['members'], 'id'))->toContain('a', 'b');
});

it('delivers cross-node Redis changes and restores memberships after a reaped node returns', function () {
    $url = getenv('MURMUR_TEST_REDIS_URL') ?: 'redis://127.0.0.1:6379';
    $client = (new Factory)->createLazyClient($url);
    try {
        await(\React\Promise\Timer\timeout($client->ping(), 3));
    } catch (Throwable $error) {
        $client->close();
        if (getenv('CI') !== false) {
            throw $error;
        }

        $this->markTestSkipped('Redis is unreachable.');
    }

    $stream = 'murmur:test:'.bin2hex(random_bytes(16));
    $prefix = RedisPresenceKeys::namespace($stream);
    $factories = [];
    $nodes = [];
    foreach (['owner', 'relay'] as $name) {
        $factories[$name] = function (string $node) use ($url, $stream, &$nodes, $name) {
            $store = new RedisPresenceStore($url, $stream, $node, 100, 100);
            $nodes[$name] = [$node, $store];

            return $store;
        };
    }
    $ownerRelay = new RedisSubscriptionRelay($url, $stream);
    $remoteRelay = new RedisSubscriptionRelay($url, $stream);
    $owner = ServerHarness::start(
        log: new RedisEventLog($url, $stream, 100),
        relay: $ownerRelay,
        makePresenceStore: $factories['owner'],
    );
    $remote = ServerHarness::start(
        log: new RedisEventLog($url, $stream, 100),
        relay: $remoteRelay,
        makePresenceStore: $factories['relay'],
    );

    try {
        for ($attempt = 0; $attempt < 100 && (! $ownerRelay->healthy() || ! $remoteRelay->healthy()); $attempt++) {
            \React\Async\delay(0.01);
        }

        $observer = openPresence($remote, 'observe');
        $initial = [$observer->next(), $observer->next()];
        expect(array_column($initial, 'event'))->toEqualCanonicalizing(['murmur.presence.members', 'murmur.presence.joined']);
        $reader = SseReader::open($owner->url('/sse?topics=news'));
        $reader->next();
        $control = json_decode($reader->next()['data'], true)['control'];
        $reader->attached();
        $token = (new TokenIssuer('test-secret-with-at-least-32-bytes'))->issue(['presence-room'], 60, [
            'id' => 'live',
            'info' => (object) ['empty' => (object) [], '0' => 'object property'],
        ]);
        $response = await((new Browser)->post(
            $remote->url('/sse/subscriptions'),
            ['Authorization' => 'Bearer '.$control],
            json_encode(['rev' => 1, 'topics' => ['news', 'presence-room'], 'tokens' => [$token]], JSON_THROW_ON_ERROR),
        ));
        expect($response->getStatusCode())->toBe(200);
        $snapshot = json_decode(presenceFrame($reader, 'members')['data']);
        $join = presenceFrame($observer, 'joined');
        expect(json_decode($join['data'], true)['data']['id'])->toBe('live');
        expect($snapshot->position)->toBe($join['id']);
        expect($snapshot->members[0]->info->empty)->toBeInstanceOf(stdClass::class);

        [$ownerId] = $nodes['owner'];
        await($client->zadd($prefix.'nodes', 0, $ownerId));
        await($nodes['relay'][1]->reap());
        expect(json_decode(presenceFrame($observer, 'left')['data'], true)['data']['id'])->toBe('live');
        $reflection = new ReflectionProperty(ServerHarness::class, 'server');
        $tracker = (new ReflectionProperty(Server::class, 'presence'))->getValue($reflection->getValue($owner));
        $tracker->check();
        $fresh = json_decode(presenceFrame($reader, 'members')['data'], true);
        expect(array_column($fresh['members'], 'id'))->toContain('live', 'observe');
        expect(presenceFrame($observer, 'joined')['id'])->toBe($fresh['position']);
    } finally {
        $keys = await($client->keys($prefix.'*'));
        await($client->del($stream, ...$keys));
        $client->close();
    }
});

it('rejects a tokenless POST and omits the capability when presence is disabled', function () {
    $h = ServerHarness::start(['presence' => false]);
    $reader = SseReader::open($h->url('/sse?topics=news'));
    $reader->start(onConnected: function (array $frame): void {
        expect(json_decode($frame['data'], true)['capabilities'])->not->toContain('presence');
    });

    expect($h->postStream('{"topics":["presence-room"]}')->status())->toBe(401);
});

it('ends a sole mismatched stream or replaces its member before grace on a later change', function (bool $public, bool $relayed) {
    $loop = new ManualPresenceLoop(Loop::get(), 60.0);
    $relay = $relayed ? new InMemorySubscriptionRelay : null;
    $h = ServerHarness::start(['presenceLeaveGraceSeconds' => 60], relay: $relay, loop: $loop);
    $receiver = $relay === null ? $h : ServerHarness::start(relay: new InMemorySubscriptionRelay(
        fn (string $node, array $request) => ($relay->handler)($request),
    ));
    $observer = openPresence($h, 'observer');
    presenceFrame($observer, 'members');
    $issuer = new TokenIssuer('test-secret-with-at-least-32-bytes');
    $a = $issuer->issue(['presence-room'], 60, ['id' => 'a']);
    $b = $issuer->issue(['presence-room'], 120, ['id' => 'b']);
    $topics = $public ? ['news', 'presence-room'] : ['presence-room'];
    $reader = SseReader::open($h->url('/sse?topics='.implode(',', $topics).'&token='.$a));
    $reader->next();
    $control = json_decode($reader->next()['data'], true)['control'];
    $reader->attached();
    expect(array_column(json_decode(presenceFrame($reader, 'members')['data'], true)['members'], 'id'))->toBe(['observer', 'a']);
    expect(json_decode(presenceFrame($observer, 'joined')['data'], true)['data']['id'])->toBe('a');
    $position = $h->log->position();

    $change = fn (int $rev) => await((new Browser)->post(
        $receiver->url('/sse/subscriptions'),
        ['Authorization' => 'Bearer '.$control],
        json_encode(['rev' => $rev, 'topics' => $topics, 'tokens' => [$b]], JSON_THROW_ON_ERROR),
    ));

    $response = json_decode((string) $change(1)->getBody(), true);
    expect($response['topics'])->toBe($public ? ['news'] : [])
        ->and($response['denied'])->toBe(['presence-room'])
        ->and($response['expires_at'])->toBeNull();
    expect($h->log->position())->toEqual($position);
    expect($loop->pendingTimers())->toBe(1);
    if (! $public) {
        expect(function () use ($reader): void {
            while (true) {
                $reader->next(0.2);
            }
        })->toThrow(RuntimeException::class, 'closed before a frame arrived');
        $loop->fire();
        expect(json_decode(presenceFrame($observer, 'left')['data'], true)['data'])->toBe(['id' => 'a']);

        return;
    }

    $response = json_decode((string) $change(2)->getBody(), true);
    expect($response['topics'])->toBe($topics)->and($response['denied'])->toBe([]);
    expect($loop->pendingTimers())->toBe(0);
    expect(json_decode(presenceFrame($observer, 'left')['data'], true)['data'])->toBe(['id' => 'a']);
    expect(json_decode(presenceFrame($observer, 'joined')['data'], true)['data']['id'])->toBe('b');
    expect(array_column(json_decode(presenceFrame($reader, 'members')['data'], true)['members'], 'id'))->toBe(['observer', 'b']);
})->with([true, false])->with([true, false]);

it('refreshes the member snapshot after a live log gap', function () {
    $log = new class extends MemoryEventLog
    {
        private Closure $gap;

        public function onGap(callable $listener): void
        {
            $this->gap = $listener(...);
        }

        public function loseHistory(): void
        {
            ($this->gap)();
        }
    };
    $h = ServerHarness::start(log: $log);
    $reader = openPresence($h, 'member');
    $first = json_decode(presenceFrame($reader, 'members')['data'], true);
    $log->append(new Event('news', 'updated'));
    $log->loseHistory();
    $refresh = json_decode(presenceFrame($reader, 'members')['data'], true);
    expect($refresh['members'])->toBe($first['members']);
    expect($refresh['position'])->not->toBe($first['position']);
});

it('delivers ordinary presence topic events without a presence store', function (bool $post, bool $customLog) {
    $log = $customLog ? new SlowReplayLog(0) : new MemoryEventLog;
    $h = ServerHarness::start(['presence' => $customLog], log: $log);
    $token = (new TokenIssuer('test-secret-with-at-least-32-bytes'))->issue(['presence-room'], 60, ['id' => 'member']);
    $reader = $post
        ? $h->postStream(json_encode(['topics' => ['presence-room'], 'tokens' => [$token]], JSON_THROW_ON_ERROR))
        : SseReader::open($h->url('/sse?topics=presence-room&token='.$token));
    expect($reader->status())->toBe(200);
    $reader->start(onConnected: function (array $frame): void {
        expect(json_decode($frame['data'], true)['capabilities'])->not->toContain('presence');
    });
    $cursor = $log->append(new Event('presence-room', 'before-reconnect'))->id;
    expect($reader->next()['event'])->toBe('before-reconnect');
    $log->append(new Event('presence-room', 'murmur.presence.joined', ['id' => 'remote']));
    $log->append(new Event('presence-room', 'updated'));
    expect($reader->next()['event'])->toBe('updated');

    $headers = ['Last-Event-ID' => (string) $cursor];
    $reconnected = $post
        ? $h->postStream(json_encode(['topics' => ['presence-room'], 'tokens' => [$token]], JSON_THROW_ON_ERROR), $headers)
        : SseReader::open($h->url('/sse?topics=presence-room&token='.$token), $headers);
    $reconnected->start(replaying: true);
    expect($reconnected->next()['event'])->toBe('updated');
    $reconnected->attached();
})->with([[false, true], [true, true], [false, false], [true, false]]);

it('strips a member returned by a custom authorizer for a null token', function () {
    $h = ServerHarness::start(authorizer: new CallbackSubscriptionAuthorizer(
        fn () => \React\Promise\resolve(new Grant(['presence-room'], time() + 60, new Member('member'))),
    ));
    expect(SseReader::open($h->url('/sse?topics=presence-room'))->status())->toBe(403);
});

it('denies a live presence change without member coverage', function (array $topics, ?array $member, bool $enabled) {
    $h = ServerHarness::start(['presence' => $enabled]);
    $token = (new TokenIssuer('test-secret-with-at-least-32-bytes'))->issue($topics, 60, $member);
    $reader = SseReader::open($h->url('/sse?topics=news'));
    $reader->next();
    $control = json_decode($reader->next()['data'], true)['control'];
    $reader->attached();
    $reply = await((new Browser)->post(
        $h->url('/sse/subscriptions'),
        ['Authorization' => 'Bearer '.$control],
        json_encode(['rev' => 1, 'topics' => ['news', 'presence-room'], 'tokens' => [$token]], JSON_THROW_ON_ERROR),
    ));
    expect(json_decode((string) $reply->getBody(), true)['denied'])->toBe(['presence-room']);
})->with([[['presence-room'], null], [['presence-other'], ['id' => 'member']]])->with([true, false]);

it('fixes the live attach position before issuing the presence join', function () {
    $log = new MemoryEventLog;
    $store = new class($log, 10) extends MemoryPresenceStore
    {
        public ?Closure $onJoin = null;

        public function join(string $topic, string $entry, Member $member): PromiseInterface
        {
            ($this->onJoin)();

            return parent::join($topic, $entry, $member);
        }
    };
    $h = ServerHarness::start(log: $log, makePresenceStore: fn () => $store);
    $reader = SseReader::open($h->url('/sse?topics=news'));
    $reader->next();
    $control = json_decode($reader->next()['data'], true)['control'];
    $reader->attached();

    $start = $log->append(new Event('elsewhere', 'updated'))->id;
    $server = (new ReflectionProperty(ServerHarness::class, 'server'))->getValue($h);
    $hub = (new ReflectionProperty(Server::class, 'hub'))->getValue($server);
    [$connection] = $hub->connections();
    expect($connection->deliveryPosition())->toBeNull();
    $observed = null;
    $store->onJoin = function () use ($connection, &$observed): void {
        $observed = $connection->deliveryPosition();
    };
    $token = (new TokenIssuer('test-secret-with-at-least-32-bytes'))->issue(['presence-room'], 60, ['id' => 'member']);
    $response = await((new Browser)->post(
        $h->url('/sse/subscriptions'),
        ['Authorization' => 'Bearer '.$control],
        json_encode(['rev' => 1, 'topics' => ['news', 'presence-room'], 'tokens' => [$token]], JSON_THROW_ON_ERROR),
    ));
    expect($observed)->toEqual($start);
    expect(json_decode((string) $response->getBody(), true)['position'])->toBe((string) $start);
    $snapshot = json_decode(presenceFrame($reader, 'members')['data'], true);
    expect(EventId::tryParse($snapshot['position'])->compare($start))->toBeGreaterThanOrEqual(0);
});

it('reports a null position after exhausting immediate retries and recovers with backoff', function () {
    $log = new MemoryEventLog;
    $store = new class($log, 100) extends MemoryPresenceStore
    {
        public bool $emptyLog = true;

        public function join(string $topic, string $entry, Member $member): PromiseInterface
        {
            return $this->emptyLog
                ? \React\Promise\resolve(new PresenceSnapshot([$member], null))
                : parent::join($topic, $entry, $member);
        }
    };
    $log->append(new Event('news', 'before'));
    $h = ServerHarness::start(log: $log, makePresenceStore: fn () => $store);
    $reader = openPresence($h, 'a');
    expect(json_decode(presenceFrame($reader, 'failed')['data'], true)['reason'])->toBe('unavailable');
    $store->emptyLog = false;
    expect(json_decode(presenceFrame($reader, 'members')['data'], true)['members'])->toBe([['id' => 'a']]);
});
