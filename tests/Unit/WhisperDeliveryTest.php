<?php

use Arttecs\Murmur\Contracts\SubscriptionRelay;
use Arttecs\Murmur\Server\Auth\ControlCredential;
use Arttecs\Murmur\Server\Auth\Grant;
use Arttecs\Murmur\Server\ChangeResult;
use Arttecs\Murmur\Server\Connection;
use Arttecs\Murmur\Server\ErrorReporter;
use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\Http\HeldConnection;
use Arttecs\Murmur\Server\Http\WhisperHandler;
use Arttecs\Murmur\Server\Hub;
use Arttecs\Murmur\Server\Metrics;
use Arttecs\Murmur\Server\Relay\ChannelSubscriptionRelay;
use Arttecs\Murmur\Server\Relay\WhisperFanout;
use Arttecs\Murmur\Server\ServerConfig;
use Arttecs\Murmur\Server\SubscriptionRegistry;
use Psr\Log\LoggerInterface;
use React\EventLoop\StreamSelectLoop;
use React\Http\Message\ServerRequest;
use React\Stream\ThroughStream;

use function React\Async\await;
use function React\Promise\resolve;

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

it('logs observed stale whisper skew once per minute for subscribed topics', function () {
    [$handler, $hub, , $metrics, $config] = whisperUnit();
    $hub->attach(new HeldConnection(new ThroughStream), ['private-room']);
    $secret = hash_hmac('sha256', 'murmur-whisper-v1', $config->secret, true);
    $now = (int) floor(microtime(true) * 1000);
    $send = function (int $timestamp) use ($handler, $secret): void {
        $message = json_encode(['private-room', $timestamp, str_repeat('b', 32), 'client-typing', '{}'], JSON_THROW_ON_ERROR);
        $handler->receiveFanout("private-room\n".hash_hmac('sha256', $message, $secret).'.'.$message);
    };
    $logger = Mockery::mock(LoggerInterface::class);
    $logger->shouldReceive('error')->once()->withArgs(fn (string $message) => preg_match('/stale.*skew.*[+]6[0-9]{4} ms/i', $message) === 1);
    $logger->shouldReceive('error')->once()->withArgs(fn (string $message) => preg_match('/stale.*skew.*-6[0-9]{4} ms/i', $message) === 1);
    ErrorReporter::logUsing($logger);

    try {
        $send($now - 61000);
        $send($now + 61000);
        (new ReflectionProperty($handler, 'lastStaleReport'))->setValue($handler, hrtime(true) - 61_000_000_000);
        $send($now + 61000);
        expect($metrics->value('murmur_whispers_dropped_total', ['reason' => 'stale']))->toBe(3);
    } finally {
        ErrorReporter::logUsing(null);
    }
});

it('ignores an unsubscribed topic before checking the MAC or decoding its body', function () {
    [$handler, , , $metrics] = whisperUnit();
    $handler->receiveFanout("private-unsubscribed\n".str_repeat('0', 64).'.invalid-and-unsigned');
    expect($metrics->value('murmur_whispers_dropped_total', ['reason' => 'unauthenticated']))->toBeNull();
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
    $prefix = match ($case) {
        'prefix mismatch' => 'private-room',
        'invalid topic' => 'presence-room',
        default => $wireTopic,
    };
    $handler->receiveFanout($prefix."\n".$wire);

    expect($output)->toBe('')
        ->and($metrics->value('murmur_whispers_dropped_total', ['reason' => 'unauthenticated']))->toBe(1);
})->with(['unsigned', 'wrong MAC', 'public topic', 'invalid topic', 'topic mismatch', 'prefix mismatch', 'wrong marker', 'missing marker', 'private member', 'wrong member', 'empty member', 'long member', 'control in member', 'SSE newline', 'oversized']);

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
    $handler->receiveFanout($topic."\n".hash_hmac('sha256', $message, $key).'.'.$message);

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

it('gives the owning worker four fifths of the relay timeout to admit a forwarded whisper', function () {
    $relay = Mockery::mock(ChannelSubscriptionRelay::class);
    $relay->shouldReceive('healthy')->once()->andReturn(true);
    $sent = null;
    $relay->shouldReceive('send')->once()->andReturnUsing(function (string $node, array $request) use (&$sent) {
        $sent = $request;

        return resolve(ChannelSubscriptionRelay::WHISPER_UNAVAILABLE);
    });
    [$handler, , , , $config] = whisperUnit($relay);
    $credential = ControlCredential::issue($config->secret, str_repeat('a', 16), str_repeat('b', 32));
    $before = hrtime(true);
    $response = await($handler(new ServerRequest('POST', '/sse/whisper', ['Authorization' => 'Bearer '.$credential], '{}')));
    $after = hrtime(true);
    $budget = (int) ($config->relayTimeoutSeconds * 0.8 * 1e9);

    expect($response->getStatusCode())->toBe(503)
        ->and($sent['admission_deadline'])->toBeGreaterThanOrEqual($before + $budget)
        ->and($sent['admission_deadline'])->toBeLessThanOrEqual($after + $budget);
});

it('bounds supervisor admission of a forwarded whisper by its admission deadline', function (?int $offsetMs, int $status, ?float $longest) {
    $config = new ServerConfig(str_repeat('x', 32), clientEvents: true, maxWhisperBytes: 64);
    $hub = new Hub;
    $loop = new StreamSelectLoop;
    $registry = new SubscriptionRegistry($config, $hub, $loop);
    $timeouts = [];
    $fanout = Mockery::mock(WhisperFanout::class);
    $fanout->shouldReceive('canPublish')->andReturn(true);
    $fanout->shouldReceive('awaitsAdmission')->andReturn(true);
    $fanout->shouldReceive('broadcast')->andReturnUsing(function (string $message, float $timeout) use (&$timeouts) {
        $timeouts[] = $timeout;

        return resolve(1);
    });
    $handler = new WhisperHandler($config, $registry, $hub, static fn () => true, new Metrics, $loop, null, $fanout);
    $connection = new HeldConnection(new ThroughStream, 4096, null);
    $connection->release();
    $registry->register($connection, ['private-room'], [new Grant(['private-room'], PHP_INT_MAX)], static fn () => null);
    $payload = ['handle' => $connection->handle, 'body' => strtr(base64_encode('{"topic":"private-room","event":"client-typing","data":1}'), '+/', '-_')];
    if ($offsetMs !== null) {
        $payload['admission_deadline'] = hrtime(true) + $offsetMs * 1_000_000;
    }
    $result = $handler->receive($payload);

    expect(($result instanceof ChangeResult ? $result : await($result))->status)->toBe($status);
    if ($longest === null) {
        expect($timeouts)->toBe([]);
    } else {
        expect($timeouts)->toHaveCount(1)
            ->and($timeouts[0])->toBeGreaterThan(0.0)
            ->and($timeouts[0])->toBeLessThanOrEqual($longest);
    }
    $connection->close();
})->with([
    'expired' => [-1, 503, null],
    'remaining time below the relay timeout' => [500, 202, 0.5],
    'no deadline' => [null, 202, 2.0],
]);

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
