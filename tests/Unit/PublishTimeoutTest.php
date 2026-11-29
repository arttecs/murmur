<?php

use Arttecs\Murmur\Exceptions\PublishFailed;
use Arttecs\Murmur\Publishers\HttpPublisher;
use Arttecs\Murmur\Server\Auth\Signature;
use Arttecs\Murmur\Server\Http\PublishHandler;
use Arttecs\Murmur\Server\Log\ReplicaEventLog;
use Arttecs\Murmur\Server\Process\Channel;
use Arttecs\Murmur\Server\Process\WorkerBus;
use Arttecs\Murmur\Server\ServerConfig;
use Illuminate\Http\Client\ConnectionException;
use Illuminate\Http\Client\Factory;
use React\EventLoop\StreamSelectLoop;
use React\Http\Message\ServerRequest;
use React\Stream\ThroughStream;

it('sets both forwarded publish windows from a valid hint and keeps defaults for other hints', function (string|array $hint, int $acceptMs, ?int $answerMs) {
    $input = new ThroughStream;
    $output = new ThroughStream;
    $loop = new StreamSelectLoop;
    $log = new ReplicaEventLog(4);
    $bus = new WorkerBus(new Channel($input, $output), $loop, $log);
    $wire = null;
    (new Channel($output, new ThroughStream))->receive(function (array $message) use (&$wire): void {
        $wire = $message;
    });
    $secret = 'test-secret-with-at-least-32-bytes';
    $handler = new PublishHandler(new ServerConfig($secret), $log, $bus->publish(...));
    $body = '{"topic":"news","event":"update"}';
    $timestamp = time();
    $start = hrtime(true);
    $result = null;
    $handler(new ServerRequest('POST', '/publish', [
        'X-Murmur-Timestamp' => (string) $timestamp,
        'X-Murmur-Signature' => Signature::sign($secret, $timestamp, $body),
        'X-Murmur-Publish-Timeout' => $hint,
    ], $body))->then(function ($response) use (&$result): void {
        $result = $response->getStatusCode();
    });

    expect($wire['deadline'] - $start)->toBeGreaterThanOrEqual($acceptMs * 1_000_000)
        ->toBeLessThan(($acceptMs + 100) * 1_000_000);
    $requests = (new ReflectionProperty($bus, 'requests'))->getValue($bus);
    $pending = (new ReflectionProperty($requests, 'pending'))->getValue($requests);
    $interval = $pending[$wire['request']][1]->getInterval();
    if ($answerMs !== null) {
        expect($interval)->toBeGreaterThan(0)->toBeLessThanOrEqual($answerMs / 1000);
        $loop->addTimer($answerMs / 1000 + 0.12, $loop->stop(...));
        $loop->run();
        expect($result)->toBe(504);
    } else {
        expect($interval)->toBe(5.0);
        $input->write(Channel::encode(['type' => 'rejected', 'request' => $wire['request']]));
        expect($result)->toBe(503);
    }
})->with([
    'short' => ['200', 160, 180],
    'malformed' => ['999.9', 4000, null],
    'floor' => ['100', 80, 90],
    'minimum' => ['1', 4000, null],
    'below floor' => ['99', 4000, null],
    'duplicate' => [['200', '200'], 4000, null],
    'negative' => ['-200', 4000, null],
    'zero' => ['0', 4000, null],
    'too large' => ['9000', 4000, null],
]);

it('advertises the HTTP deadline and classifies retry safety without downgrading the batch', function (?int $status) {
    $http = new Factory;
    $requests = 0;
    $http->fake(function ($request) use ($status, &$requests) {
        $requests++;
        expect($request->header('X-Murmur-Publish-Timeout'))->toBe(['2000'])
            ->and($request->data()['topics'])->toBe(['news', 'sports']);

        if ($status === null) {
            throw new ConnectionException('Operation timed out');
        }

        return Factory::response([], $status);
    });
    $publisher = new HttpPublisher($http, 'http://127.0.0.1', 'test-secret-with-at-least-32-bytes');

    try {
        $publisher->publishToTopics(['news', 'sports'], 'update');
        test()->fail('Expected the publish to fail.');
    } catch (PublishFailed $exception) {
        expect($exception->isSafeToRetry())->toBe($status === 503)
            ->and($exception->hasUnknownOutcome())->toBe($status !== 503)
            ->and($exception->getMessage())->toContain($status === 503 ? 'safe to retry' : 'may duplicate');
    }
    expect($requests)->toBe(1);
})->with([[503], [504], [null]]);

it('omits the hint for unusable publisher timeouts', function (float $timeout) {
    $http = new Factory;
    $http->fake(['*' => Factory::response([], 202)]);
    $publisher = new HttpPublisher($http, 'http://127.0.0.1', 'test-secret-with-at-least-32-bytes', $timeout);
    $publisher->publishToTopics(['news'], 'update');
    $http->assertSent(fn ($request) => ! $request->hasHeader('X-Murmur-Publish-Timeout'));
})->with([[0.0], [-1.0], [INF], [NAN], [5.1]]);

it('reports accepted topics when a later request in a split publish fails', function (array $statuses, int $limit, array $accepted) {
    $http = new Factory;
    $sequence = $http->fakeSequence();
    foreach ($statuses as $status) {
        $sequence->pushStatus($status);
    }
    $publisher = new HttpPublisher($http, 'http://127.0.0.1', 'test-secret-with-at-least-32-bytes', maxTopicsPerPublish: $limit);

    try {
        $publisher->publishToTopics(['a', 'b', 'c', 'd'], 'update');
        test()->fail('Expected a failed publish.');
    } catch (PublishFailed $exception) {
        expect($exception->getCode())->toBe(503)
            ->and($exception->isSafeToRetry())->toBeFalse()
            ->and($exception->hasUnknownOutcome())->toBeFalse()
            ->and($exception->acceptedTopics())->toBe($accepted)
            ->and($exception->getMessage())->toContain('Some topics were already published');
    }
})->with([
    'topic limit' => [[202, 503], 2, ['a', 'b']],
    'payload limit' => [[413, 202, 503], 4, ['a', 'b']],
    'older server' => [[422, 202, 503], 4, ['a']],
]);

it('classifies transport failures before and after connecting without an HTTP code', function (bool $refuse) {
    $listener = stream_socket_server('tcp://127.0.0.1:0');
    $address = stream_socket_get_name($listener, false);
    if ($refuse) {
        fclose($listener);
    }

    try {
        $publisher = new HttpPublisher(new Factory, 'http://'.$address, 'test-secret-with-at-least-32-bytes', 0.25, 0.1);
        $publisher->publishToTopics(['news'], 'update');
        test()->fail('Expected a transport failure.');
    } catch (PublishFailed $exception) {
        expect($exception->getCode())->toBe(0)
            ->and($exception->isSafeToRetry())->toBe($refuse)
            ->and($exception->hasUnknownOutcome())->toBe(! $refuse)
            ->and($exception->acceptedTopics())->toBe([]);
    } finally {
        if (is_resource($listener)) {
            fclose($listener);
        }
    }
})->with([true, false])->skip(! extension_loaded('curl'));

it('rejects an expired publish without writing to the pipe', function () {
    $output = new ThroughStream;
    $output->on('data', fn () => test()->fail('An expired publish was written.'));
    $loop = new StreamSelectLoop;
    $log = new ReplicaEventLog(4);
    $bus = new WorkerBus(new Channel(new ThroughStream, $output), $loop, $log);
    $secret = 'test-secret-with-at-least-32-bytes';
    $handler = new PublishHandler(new ServerConfig($secret), $log,
        fn (array $events) => $bus->publish($events, 5000, hrtime(true) - 4_200_000_000));
    $body = '{"topic":"news","event":"update"}';
    $timestamp = time();
    $status = null;
    $handler(new ServerRequest('POST', '/publish', [
        'X-Murmur-Timestamp' => (string) $timestamp,
        'X-Murmur-Signature' => Signature::sign($secret, $timestamp, $body),
    ], $body))->then(function ($response) use (&$status): void {
        $status = $response->getStatusCode();
    });
    expect($status)->toBe(503);
});
