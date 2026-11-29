<?php

use Arttecs\Murmur\Contracts\SubscriptionRelay;
use Arttecs\Murmur\Server\Auth\ControlCredential;
use Arttecs\Murmur\Server\Connection;
use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\Http\HeldConnection;
use Arttecs\Murmur\Server\Http\WhisperHandler;
use Arttecs\Murmur\Server\Hub;
use Arttecs\Murmur\Server\Metrics;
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
    $handler = new WhisperHandler($config, $registry, $hub, $accepting, new Metrics, $loop, null, null);
    $credential = ControlCredential::issue($config->secret, str_repeat('a', 16), str_repeat('b', 32));
    $response = $handler(new ServerRequest('POST', '/sse/whisper', ['Authorization' => 'Bearer '.$credential], '{"topic":"private-room","event":"client-typing","data":true}'));

    expect($response->getStatusCode())->toBe(503);
});

it('rejects stale and future signed whispers and skips decoding on unsubscribed nodes', function () {
    $config = new ServerConfig(str_repeat('x', 32), clientEvents: true);
    $hub = new Hub;
    $loop = new StreamSelectLoop;
    $metrics = new Metrics;
    $registry = new SubscriptionRegistry($config, $hub, $loop);
    $handler = new WhisperHandler($config, $registry, $hub, static fn () => true, $metrics, $loop, null, null);
    $secret = hash_hmac('sha256', 'murmur-whisper-v1', $config->secret, true);
    $now = (int) floor(microtime(true) * 1000);
    $send = function (int $timestamp, string $data) use ($handler, $secret): void {
        $message = json_encode(['private-room', $timestamp, str_repeat('b', 32), 'client-typing', $data], JSON_THROW_ON_ERROR);
        $handler->receiveFanout(hash_hmac('sha256', $message, $secret).'.'.$message);
    };

    $send($now - 61000, '{}');
    $send($now + 61000, '{}');
    $send($now, 'invalid-but-unused');
    expect($metrics->value('murmur_whispers_dropped_total', ['reason' => 'stale']))->toBe(2)
        ->and($metrics->value('murmur_whispers_dropped_total', ['reason' => 'unauthenticated']))->toBeNull();
});

it('caps whisper rates at one million', function (string $setting) {
    expect(fn () => new ServerConfig(...[$setting => 1000001, 'secret' => str_repeat('x', 32)]))
        ->toThrow(InvalidArgumentException::class, '1000000');
})->with(['whispersPerMinute', 'whisperSendsPerMinute']);

function whisperUnit(?SubscriptionRelay $relay = null, ?Closure $accepting = null, int $maxBytes = 64): array
{
    $config = new ServerConfig(str_repeat('x', 32), clientEvents: true, maxWhisperBytes: $maxBytes);
    $hub = new Hub;
    $loop = new StreamSelectLoop;
    $metrics = new Metrics;
    $registry = new SubscriptionRegistry($config, $hub, $loop);
    $handler = new WhisperHandler($config, $registry, $hub, $accepting ?? static fn () => true, $metrics, $loop, $relay, null);

    return [$handler, $hub, $registry, $metrics, $config];
}

it('accepts only authenticated, fresh and structurally valid whisper frames', function (string $case) {
    [$handler, $hub, , $metrics, $config] = whisperUnit();
    $topic = 'presence-room';
    $stream = new ThroughStream;
    $connection = new HeldConnection($stream, 4096, metrics: $metrics);
    $hub->attach($connection, [$topic, 'private-room', 'news']);
    $connection->release();
    $output = '';
    $stream->on('data', function (string $frame) use (&$output): void {
        $output .= $frame;
    });
    $wireTopic = match ($case) {
        'public topic' => 'news',
        'invalid topic' => 'presence-bad topic',
        'private member' => 'private-room',
        default => $topic,
    };
    $envelope = [
        'topic' => $case === 'topic mismatch' ? 'private-room' : $wireTopic,
        'data' => $case === 'oversized' ? str_repeat('x', 8192) : true,
        'whisper' => $case === 'wrong marker' ? 1 : true,
        'member' => match ($case) {
            'wrong member' => 1,
            'empty member' => '',
            'long member' => str_repeat('a', 129),
            'control in member' => "alice\n",
            default => 'alice',
        },
    ];
    if ($case === 'public topic') {
        unset($envelope['member']);
    }
    if ($case === 'missing marker') {
        unset($envelope['whisper']);
    }
    $encoded = json_encode($envelope, $case === 'SSE newline' ? JSON_PRETTY_PRINT : 0);
    $message = json_encode([$wireTopic, (int) floor(microtime(true) * 1000), str_repeat('b', 32), 'client-typing', $encoded]);
    $secret = hash_hmac('sha256', 'murmur-whisper-v1', $config->secret, true);
    $wire = match ($case) {
        'unsigned' => $message,
        'wrong MAC' => str_repeat('0', 64).'.'.$message,
        default => hash_hmac('sha256', $message, $secret).'.'.$message,
    };
    $handler->receiveFanout($wire);

    expect($output)->toBe('')
        ->and($metrics->value('murmur_whispers_dropped_total', ['reason' => 'unauthenticated']))->toBe(1);
})->with(['unsigned', 'wrong MAC', 'public topic', 'invalid topic', 'topic mismatch', 'wrong marker', 'missing marker', 'private member', 'wrong member', 'empty member', 'long member', 'control in member', 'SSE newline', 'oversized']);

it('delivers a whisper to an attached subscriber and skips one still replaying', function () {
    [$handler, $hub, , $metrics, $config] = whisperUnit();
    $topic = 'private-room';
    $waiting = new HeldConnection(new ThroughStream, 4096, metrics: $metrics);
    $attached = new HeldConnection(new ThroughStream, 4096, metrics: $metrics);
    $hub->attach($waiting, [$topic]);
    $hub->attach($attached, [$topic]);
    $attached->release();
    $data = '{"topic":"private-room","data":true,"whisper":true}';
    $message = json_encode([$topic, (int) floor(microtime(true) * 1000), str_repeat('b', 32), 'client-typing', $data]);
    $key = hash_hmac('sha256', 'murmur-whisper-v1', $config->secret, true);
    $handler->receiveFanout(hash_hmac('sha256', $message, $key).'.'.$message);

    expect($metrics->value('murmur_whispers_delivered_total'))->toBe(1);
});

it('bounds and validates relayed whisper requests before opening a stream bucket', function (string $handle, string $body, int $status) {
    [$handler] = whisperUnit();

    expect($handler->receive(['handle' => $handle, 'body' => $body])->status)->toBe($status);
})->with([
    'invalid handle' => [str_repeat('g', 32), 'eA==', 400],
    'invalid body' => [str_repeat('a', 32), '%', 400],
    'encoded size' => [str_repeat('a', 32), str_repeat('%', 92), 413],
    'decoded size at encoded boundary' => [str_repeat('a', 32), str_repeat('A', 88), 413],
]);

it('caps pending forwarded whispers before calling the relay', function () {
    $relay = Mockery::mock(SubscriptionRelay::class);
    $relay->shouldReceive('healthy')->once()->andReturn(true);
    $relay->shouldNotReceive('send');
    [$handler, , , , $config] = whisperUnit($relay);
    (new ReflectionProperty($handler, 'pending'))->setValue($handler, 1000);
    $credential = ControlCredential::issue($config->secret, str_repeat('a', 16), str_repeat('b', 32));
    $response = $handler(new ServerRequest('POST', '/sse/whisper', ['Authorization' => 'Bearer '.$credential], '{}'));

    expect($response->getStatusCode())->toBe(429)
        ->and($response->getHeaderLine('Retry-After'))->toBe('1');
});

it('rechecks draining after reading a local whisper request', function () {
    $checks = 0;
    [$handler, , $registry, , $config] = whisperUnit(accepting: function () use (&$checks): bool {
        return ++$checks === 1;
    });
    $credential = ControlCredential::issue($config->secret, $registry->node, str_repeat('b', 32));
    $response = $handler(new ServerRequest('POST', '/sse/whisper', ['Authorization' => 'Bearer '.$credential], '{}'));

    expect($response->getStatusCode())->toBe(503);
});

it('forgets the owner whisper limiter bucket when the stream closes', function () {
    [, , $registry] = whisperUnit();
    $connection = new HeldConnection(new ThroughStream, 4096, null);
    $connection->release();
    $registry->register($connection, ['news'], [], static fn () => null);
    $registry->admitWhisper($connection->handle);
    $limiter = (new ReflectionProperty($registry, 'whisperLimiter'))->getValue($registry);
    $buckets = new ReflectionProperty($limiter, 'buckets');
    expect($buckets->getValue($limiter))->toHaveKey($connection->handle);
    $connection->close();
    expect($buckets->getValue($limiter))->toBe([]);
});
