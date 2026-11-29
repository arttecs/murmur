<?php

use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Tests\Support\ServerHarness;
use Arttecs\Murmur\Tests\Support\SseReader;

it('streams a public topic opened with a JSON body', function () {
    $h = ServerHarness::start();
    $r = $h->postStream('{"topics":["news"]}');
    expect($r->status())->toBe(200)
        ->and($r->header('Content-Type'))->toBe('text/event-stream')
        ->and($r->header('X-Murmur-Protocol'))->toBe('1');
    $r->start();
    expect($h->publish('news', 'updated')->getStatusCode())->toBe(202);
    expect($r->next()['event'])->toBe('updated');
});

it('authorizes a private topic with a token in the body', function () {
    $h = ServerHarness::start();
    $r = $h->postStream(json_encode(['topics' => ['private-news'], 'tokens' => [$h->token(['private-news'])]]));
    expect($r->status())->toBe(200);
    $r->start();
    $h->publish('private-news', 'updated');
    expect($r->next()['event'])->toBe('updated');
});

it('replays from the Last-Event-ID header and prefers it over lastEventId', function () {
    $h = ServerHarness::start();
    $first = $h->log->append(new Event('news', 'first'));
    $second = $h->log->append(new Event('news', 'second'));
    $r = $h->postStream(json_encode(['topics' => ['news'], 'lastEventId' => (string) $second->id]), ['Last-Event-ID' => (string) $first->id]);
    expect($r->status())->toBe(200);
    $r->start(replaying: true);
    expect($r->next()['event'])->toBe('second');
    $r->attached();
});

it('honours connection and fresh from the body', function () {
    $h = ServerHarness::start();
    $id = str_repeat('a', 32);
    $first = $h->log->append(new Event('news', 'first'));
    $h->log->append(new Event('sports', 'skipped'));
    $h->log->append(new Event('news', 'excluded', except: $id));
    $h->log->append(new Event('news', 'replayed'));
    $r = $h->postStream(json_encode(['topics' => ['news', 'sports'], 'fresh' => ['sports'], 'connection' => $id, 'lastEventId' => (string) $first->id]));
    expect($r->status())->toBe(200);
    $r->start(replaying: true);
    expect($r->next()['event'])->toBe('replayed');
    $r->attached();
    $h->publish('sports', 'live');
    expect($r->next()['event'])->toBe('live');
});

it('rejects malformed bodies with 400', function (string $body) {
    expect(ServerHarness::start(['maxTopicsPerConnection' => 2])->postStream($body)->status())->toBe(400);
})->with([
    'not JSON', '[]', '{}', '{"topics":"news"}', '{"topics":{"0":"news"}}', '{"topics":[1]}',
    '{"topics":["a b"]}', '{"topics":["a","b","c"]}', '{"topics":["a"],"tokens":[""]}',
    '{"topics":["a"],"tokens":["a","b","c"]}', '{"topics":["a"],"fresh":["b"]}',
    '{"topics":["a"],"connection":"bad"}', '{"topics":["a"],"lastEventId":123}',
]);

it('rejects a body over maxSubscriptionBytes with 413', function () {
    expect(ServerHarness::start(['maxSubscriptionBytes' => 16, 'maxPayloadBytes' => 65536])->postStream('{"topics":["news"]}')->status())->toBe(413);
});

it('announces the post capability in murmur.connected', function () {
    $id = str_repeat('a', 32);
    $r = ServerHarness::start()->postStream(json_encode(['topics' => ['news'], 'connection' => $id]));
    expect($r->status())->toBe(200);
    $r->next();
    expect($r->nextRaw())->toMatch('/\Aevent: murmur\.connected\ndata: \{"connection_id":"'.$id.'","protocol":1,"capabilities":\["post","tab-exclusion","presence"\],"heartbeat":20,"control":"v1\.[0-9a-f]{16}\.[0-9a-f]{32}\.[A-Za-z0-9_-]{43}"\}\z/');
});

it('advertises the configured heartbeat interval on both stream endpoints', function (string $method) {
    $h = ServerHarness::start(['heartbeatSeconds' => 12.5]);
    $r = $method === 'GET'
        ? SseReader::open($h->url('/sse?topics=news'))
        : $h->postStream('{"topics":["news"]}');

    $r->next();
    $frame = $r->next();

    expect($frame['event'])->toBe('murmur.connected');
    expect(json_decode($frame['data'], true, flags: JSON_THROW_ON_ERROR)['heartbeat'] ?? null)->toBe(12.5);
})->with(['GET', 'POST']);
