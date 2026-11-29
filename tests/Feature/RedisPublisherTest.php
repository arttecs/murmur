<?php

use Arttecs\Murmur\Broadcasting\MurmurBroadcaster;
use Arttecs\Murmur\Console\Commands\ServeCommand;
use Arttecs\Murmur\Contracts\Publisher;
use Arttecs\Murmur\Exceptions\PublishFailed;
use Arttecs\Murmur\Facades\Murmur;
use Arttecs\Murmur\MurmurManager;
use Arttecs\Murmur\Publishers\RedisPublisher;
use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\Log\RedisEventLog;
use Arttecs\Murmur\Tests\Support\ServerHarness;
use Arttecs\Murmur\Tests\Support\SseReader;

use function React\Async\await;
use function React\Async\delay;

it('selects the redis publisher from config', function () {
    config(['murmur.driver' => 'redis']);
    expect(app(Publisher::class))->toBeInstanceOf(RedisPublisher::class);
});

it('uses the redis client requested by the environment', function () {
    $client = env('REDIS_CLIENT');

    if (! is_string($client) || $client === '') {
        $this->markTestSkipped('REDIS_CLIENT is not set.');
    }

    expect(config('database.redis.client'))->toBe($client);
    expect(get_class(app('redis')->connection()))->toContain($client === 'predis' ? 'Predis' : 'PhpRedis');
});

it('writes entries the server log can read, despite the laravel key prefix', function () {
    [$client, $key, $url] = redisStream();
    config([
        'murmur.driver' => 'redis',
        'murmur.redis.connection' => 'default',
        'murmur.redis.url' => $url,
        'murmur.redis.stream' => $key,
        'database.redis.default' => ['url' => $url],
        'database.redis.options.prefix' => 'app_',
    ]);
    $log = app(ServeCommand::class)->makeLog();
    $this->redisFixtures[$key]['log'] = $log;
    $readerId = redisReaderId($log);
    $seen = [];
    $log->subscribe(function (Event $e) use (&$seen) {
        $seen[] = $e;
    });

    try {
        waitForRedisReader($client, $readerId);
        Murmur::publish('news', 'updated', ['id' => 7]);
        delay(0.1);
        expect($seen)->toHaveCount(1);
        expect($seen[0]->topic)->toBe('news');
        expect($seen[0]->name)->toBe('updated');
        expect($seen[0]->data)->toEqual((object) ['id' => 7]);
    } finally {
        await($client->del('app_'.$key));
    }
});

it('rejects an unknown driver', function () {
    config(['murmur.driver' => 'carrier-pigeon']);
    app(Publisher::class);
})->throws(InvalidArgumentException::class);

it('reports a payload that cannot be encoded as a publish failure', function () {
    [, $key, $url] = redisStream();
    config(['murmur.driver' => 'redis', 'murmur.redis.stream' => $key, 'database.redis.default' => ['url' => $url], 'database.redis.options.prefix' => '']);

    try {
        Murmur::publish('news', 'updated', ['value' => INF]);
    } catch (PublishFailed $exception) {
        expect($exception->getPrevious())->toBeInstanceOf(JsonException::class);
        expect($exception->hasUnknownOutcome())->toBeFalse();

        return;
    }

    $this->fail('The publish did not fail.');
});

it('reports a redis error reply as a publish failure', function () {
    [$client, $key, $url] = redisStream();
    config(['murmur.driver' => 'redis', 'murmur.redis.stream' => $key, 'database.redis.default' => ['url' => $url], 'database.redis.options.prefix' => '']);
    await($client->set($key, 'not a stream'));

    try {
        Murmur::publish('news', 'updated');
    } catch (PublishFailed $exception) {
        expect($exception->getPrevious()->getMessage())->toContain('WRONGTYPE');
        expect($exception->hasUnknownOutcome())->toBeTrue();
        expect($exception->isSafeToRetry())->toBeFalse();

        return;
    }

    $this->fail('The publish did not fail.');
});

it('rejects an encoded redis payload above the configured limit', function () {
    [$client, $key, $url] = redisStream();
    config([
        'murmur.driver' => 'redis',
        'murmur.redis.stream' => $key,
        'murmur.server.max_payload_bytes' => 8,
        'database.redis.default' => ['url' => $url],
        'database.redis.options.prefix' => '',
    ]);

    Murmur::publish('news', 'fits', '123456');
    expect(fn () => Murmur::publish('news', 'oversized', '1234567'))->toThrow(PublishFailed::class);
    expect(await($client->xlen($key)))->toBe(1);
});

it('delivers the same data frame through http and redis', function (string $json) {
    [, $key, $url] = redisStream();
    config([
        'murmur.driver' => 'redis',
        'murmur.redis.url' => $url,
        'murmur.redis.stream' => $key,
        'database.redis.default' => ['url' => $url],
        'database.redis.options.prefix' => '',
    ]);

    $redis = ServerHarness::start(log: app(ServeCommand::class)->makeLog());
    $http = ServerHarness::start();
    $redisSubscriber = SseReader::open($redis->url('/sse?topics=news'));
    $httpSubscriber = SseReader::open($http->url('/sse?topics=news'));
    $redisSubscriber->start();
    $httpSubscriber->start();

    expect($http->rawPublish('{"topic":"news","event":"updated","data":'.$json.'}')->getStatusCode())->toBe(202);
    Murmur::publish('news', 'updated', json_decode($json, flags: JSON_THROW_ON_ERROR));

    $expected = '{"topic":"news","data":'.$json.'}';
    expect($httpSubscriber->next()['data'])->toBe($expected);
    expect($redisSubscriber->next()['data'])->toBe($expected);
})->with(['{"meta":{}}', '{"list":[]}', '{"list":[{},[],{"nested":[]}]}', 'null', '42', '"hello"']);

it('excludes a sender on another redis-backed node and skips invalid stored identifiers', function () {
    [$client, $key, $url] = redisStream();
    config([
        'murmur.driver' => 'redis',
        'murmur.redis.url' => $url,
        'murmur.redis.stream' => $key,
        'database.redis.default' => ['url' => $url],
        'database.redis.options.prefix' => '',
    ]);
    $firstNode = ServerHarness::start(log: app(ServeCommand::class)->makeLog());
    $secondNode = ServerHarness::start(log: app(ServeCommand::class)->makeLog());
    $id = str_repeat('b', 32);
    $reader = SseReader::open($firstNode->url('/sse?topics=news'));
    $sender = SseReader::open($secondNode->url('/sse?topics=news&connection='.$id));
    $reader->start();
    $sender->start();

    $cursor = xadd($key, 'news', 'cursor');
    expect($reader->next()['id'])->toBe($cursor);
    expect($sender->next()['id'])->toBe($cursor);
    await($client->xadd($key, '*', 'topic', 'news', 'name', 'malformed', 'data', 'null', 'except', 'short'));
    Murmur::publish('news', 'excluded', except: $id);
    Murmur::publish('news', 'visible');

    expect($reader->next()['event'])->toBe('excluded');
    expect($reader->next()['event'])->toBe('visible');
    expect($sender->next()['event'])->toBe('visible');

    $reopened = SseReader::open($secondNode->url('/sse?topics=news&connection='.$id.'&lastEventId='.$cursor));
    $reopened->start(replaying: true);
    expect($reopened->next()['event'])->toBe('visible');
    $reopened->attached();
});

it('appends Redis fan-out entries in order with the single-publish fields', function () {
    [$client, $key, $url] = redisStream();
    config(['murmur.driver' => 'redis', 'murmur.redis.stream' => $key, 'database.redis.default' => ['url' => $url], 'database.redis.options.prefix' => '']);
    $except = str_repeat('a', 32);
    Murmur::publish('news', 'updated', ['id' => 7], $except);
    Murmur::publishToTopics(['news', 'updates'], 'updated', ['id' => 7], $except);
    $entries = await($client->xrange($key, '-', '+'));

    expect($entries)->toHaveCount(3);
    expect($entries[1][1])->toBe($entries[0][1]);
    expect($entries[2][1])->toBe(['topic', 'updates', 'name', 'updated', 'data', '{"id":7}', 'except', $except]);
});

it('leaves an incompatible Redis key untouched when a batch fails', function () {
    [$client, $key, $url] = redisStream();
    config(['murmur.driver' => 'redis', 'murmur.redis.stream' => $key, 'database.redis.default' => ['url' => $url], 'database.redis.options.prefix' => '']);
    await($client->set($key, 'not a stream'));

    expect(fn () => Murmur::publishToTopics(['news', 'updates'], 'updated'))->toThrow(PublishFailed::class);
    expect(await($client->get($key)))->toBe('not a stream');
});

it('prevents applications publishing presence log events directly to Redis', function () {
    [$client, $key, $url] = redisStream();
    config(['murmur.driver' => 'redis', 'murmur.redis.stream' => $key, 'database.redis.default' => ['url' => $url], 'database.redis.options.prefix' => '']);
    $publisher = app(Publisher::class);

    expect(fn () => $publisher->publish(new Event('presence-room', 'murmur.presence.joined')))
        ->toThrow(PublishFailed::class);
    expect(fn () => $publisher->publishToTopics(['presence-room'], 'murmur.presence.left'))
        ->toThrow(PublishFailed::class);
    expect(await($client->xlen($key)))->toBe(0);
});

it('nests marker-shaped payloads from Laravel Redis publishing paths', function (string $path) {
    [, $key, $url] = redisStream();
    config([
        'murmur.driver' => 'redis',
        'murmur.redis.url' => $url,
        'murmur.redis.stream' => $key,
        'database.redis.default' => ['url' => $url],
        'database.redis.options.prefix' => '',
    ]);
    $h = ServerHarness::start(log: new RedisEventLog($url, $key));
    $reader = SseReader::open($h->url('/sse?topics=news'));
    $reader->start();
    $payload = ['whisper' => true, 'member' => 'forged', 'except_tab' => '0123456789abcdef'];
    match ($path) {
        'single' => Murmur::publish('news', 'client-typing', $payload),
        'batch' => Murmur::publishToTopics(['news', 'updates'], 'client-typing', $payload),
        'stream' => Murmur::stream('news')->emit('client-typing', $payload),
        'broadcaster' => (new MurmurBroadcaster(app(MurmurManager::class)))->broadcast(['news', 'updates'], 'client-typing', $payload),
    };
    $frame = $reader->next();

    expect($frame['id'])->not->toBeNull()
        ->and(json_decode($frame['data'], true))->toBe(['topic' => 'news', 'data' => $payload]);
})->with(['single', 'batch', 'stream', 'broadcaster']);

it('delivers redis tab exclusions across nodes and keeps publisher fields nested', function (bool $batch) {
    [, $key, $url] = redisStream();
    config([
        'murmur.driver' => 'redis',
        'murmur.redis.stream' => $key,
        'database.redis.default' => ['url' => $url],
        'database.redis.options.prefix' => '',
    ]);
    $first = ServerHarness::start(log: new RedisEventLog($url, $key, 10000));
    $second = ServerHarness::start(log: new RedisEventLog($url, $key, 10000));
    $id = str_repeat('a', 32);
    $tab = '0123456789abcdef';
    $data = ['except_tab' => 'publisher'];
    $sender = SseReader::open($first->url('/sse?topics=news&connection='.$id));
    $other = SseReader::open($second->url('/sse?topics=news'));
    $sender->start();
    $other->start();
    Murmur::publish('news', 'before');
    $cursor = $sender->next()['id'];
    expect($other->next()['id'])->toBe($cursor);

    if ($batch) {
        Murmur::publishToTopics(['news', 'updates'], 'update', $data, "$id.$tab");
    } else {
        Murmur::publish('news', 'update', $data, "$id.$tab");
    }

    $frame = $sender->next();
    expect(json_decode($frame['data'], true))->toBe(['topic' => 'news', 'data' => $data, 'except_tab' => $tab]);
    $received = $other->next();
    expect($received['id'])->toBe($frame['id'])
        ->and(json_decode($received['data'], true))->toBe(['topic' => 'news', 'data' => $data]);

    $sender->close();
    $reconnected = SseReader::open($second->url('/sse?topics=news&connection='.$id), ['Last-Event-ID' => $cursor]);
    $reconnected->start(replaying: true);
    expect($reconnected->next())->toBe($frame);
    $reconnected->attached();
})->with(['XADD' => [false], 'Lua batch' => [true]]);

/**
 * The previous decoder mapped field pairs and read only `topic`, `name`, `data`, and `except`:
 * return new Event($values['topic'], $values['name'], $data, $id, $values['except'] ?? null);
 */
it('stores tab exclusions in fields that previous Redis readers can consume', function () {
    [$client, $key, $url] = redisStream();
    config(['murmur.driver' => 'redis', 'murmur.redis.stream' => $key, 'database.redis.default' => ['url' => $url], 'database.redis.options.prefix' => '']);
    $base = str_repeat('a', 32);
    $tab = '0123456789abcdef';

    Murmur::publish('news', 'updated', except: "$base.$tab");
    Murmur::publishToTopics(['news', 'updates'], 'updated', except: "$base.$tab");
    $fields = array_column(await($client->xrange($key, '-', '+')), 1);

    expect($fields)->toBe(array_map(
        fn (string $topic): array => ['topic', $topic, 'name', 'updated', 'data', 'null', 'except', $base, 'except_tab', $tab],
        ['news', 'news', 'updates'],
    ));
});
