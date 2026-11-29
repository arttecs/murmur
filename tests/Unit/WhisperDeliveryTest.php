<?php

use Arttecs\Murmur\Server\Auth\ControlCredential;
use Arttecs\Murmur\Server\Connection;
use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\Http\WhisperHandler;
use Arttecs\Murmur\Server\Hub;
use Arttecs\Murmur\Server\Metrics;
use Arttecs\Murmur\Server\RateLimiter;
use Arttecs\Murmur\Server\Relay\RecentKeys;
use Arttecs\Murmur\Server\ServerConfig;
use Arttecs\Murmur\Server\SubscriptionRegistry;
use React\EventLoop\StreamSelectLoop;
use React\Http\Message\ServerRequest;
use React\Stream\ThroughStream;

it('drops whispers under backpressure without dropping ordinary events', function () {
    $stream = new ThroughStream;
    $metrics = new Metrics;
    $connection = new Connection($stream, 256, $metrics);
    $output = [];
    $stream->on('data', function (string $frame) use (&$output): void {
        $output[] = $frame;
    });

    $stream->pause();
    $connection->send(str_repeat('a', 129));
    $connection->sendWhisper("event: client-typing\n\n");
    $event = new Event('news', 'ordinary');
    $connection->sendEvent($event);
    $stream->resume();
    $connection->sendWhisper("event: client-after-drain\n\n");

    expect(implode('', $output))->toContain('event: ordinary', 'event: client-after-drain')
        ->not->toContain('event: client-typing')
        ->and($metrics->value('murmur_whispers_dropped_total', ['reason' => 'slow']))->toBe(1)
        ->and($metrics->value('murmur_whispers_delivered_total'))->toBe(1);
});

it('refuses to forward a whisper if draining begins while reading the request', function () {
    $config = new ServerConfig(str_repeat('x', 32), clientEvents: true);
    $hub = new Hub;
    $loop = new StreamSelectLoop;
    $registry = new SubscriptionRegistry($config, $hub, $loop);
    $checks = 0;
    $accepting = function () use (&$checks): bool {
        return ++$checks === 1;
    };
    $handler = new WhisperHandler($config, $registry, $hub, $accepting, new Metrics, $loop, null, null, new RateLimiter(1), new RecentKeys, new RecentKeys);
    $credential = ControlCredential::issue($config->secret, str_repeat('a', 16), str_repeat('b', 32));
    $response = $handler(new ServerRequest('POST', '/sse/whisper', ['Authorization' => 'Bearer '.$credential], '{"topic":"private-room","event":"client-typing","data":true}'));

    expect($response->getStatusCode())->toBe(503);
});
