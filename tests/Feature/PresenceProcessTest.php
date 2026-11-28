<?php

use Arttecs\Murmur\Server\Auth\TokenIssuer;
use Arttecs\Murmur\Server\Log\RedisEventLog;
use Arttecs\Murmur\Server\Presence\RedisPresenceKeys;
use Arttecs\Murmur\Server\Presence\RedisPresenceStore;
use Arttecs\Murmur\Tests\Support\ServerHarness;
use Arttecs\Murmur\Tests\Support\SseReader;

use function React\Async\await;

it('reaps the presence of a killed serving process', function () {
    [$client, $stream, $url] = redisStream();
    $port = ServerHarness::availablePort();
    $process = workerServingProcess($port, [
        'MURMUR_DRIVER' => 'redis',
        'MURMUR_REDIS_URL' => $url,
        'MURMUR_REDIS_STREAM' => $stream,
        'REDIS_PREFIX' => '',
        'MURMUR_METRICS_STORE' => '',
    ]);
    $prefix = RedisPresenceKeys::namespace($stream);
    $store = null;
    $observerServer = ServerHarness::start(
        ['secret' => config('murmur.secret')],
        new RedisEventLog($url, $stream),
        makePresenceStore: function (string $node) use ($url, $stream, &$store) {
            return $store = new RedisPresenceStore($url, $stream, $node, 10000, 100);
        },
    );

    $subscribe = function (string $base, string $member): array {
        $token = (new TokenIssuer(config('murmur.secret')))->issue(['presence-room'], 60, ['id' => $member]);
        $reader = SseReader::open($base.'/sse?topics=presence-room&token='.$token);
        $reader->next();
        $connected = json_decode($reader->next()['data'], true);
        $reader->attached();
        expect($reader->next()['event'])->toBe('murmur.presence.members');

        return [$reader, explode('.', $connected['control'])[1]];
    };

    try {
        [$observer] = $subscribe($observerServer->url(''), 'observer');
        expect($observer->next()['event'])->toBe('murmur.presence.joined');
        $process->start();
        waitForMetricsCondition(fn () => str_contains($process->getOutput(), 'Murmur is listening'), $process);
        [, $killed] = $subscribe("http://127.0.0.1:{$port}", 'killed');
        $joined = $observer->next();
        expect($joined['event'])->toBe('murmur.presence.joined');
        expect(json_decode($joined['data'], true)['data']['id'])->toBe('killed');

        $process->signal(SIGKILL);
        waitForMetricsCondition(fn () => ! $process->isRunning());
        await($client->zadd($prefix.'nodes', 0, $killed));
        await($store->reap());

        $left = $observer->next();
        expect($left['event'])->toBe('murmur.presence.left')
            ->and(json_decode($left['data'], true)['data']['id'])->toBe('killed');
    } finally {
        $process->stop(0);
        $observerServer->stop();
        $keys = await($client->keys($prefix.'*'));
        if ($keys !== []) {
            await($client->del(...$keys));
        }
    }
});
