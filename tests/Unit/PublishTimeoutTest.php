<?php

use Arttecs\Murmur\Exceptions\PublishFailed;
use Arttecs\Murmur\Publishers\HttpPublisher;
use Arttecs\Murmur\Server\Auth\Signature;
use Arttecs\Murmur\Server\Http\PublishHandler;
use Arttecs\Murmur\Server\Log\ReplicaEventLog;
use Arttecs\Murmur\Server\Process\Channel;
use Arttecs\Murmur\Server\Process\WorkerBus;
use Arttecs\Murmur\Server\ServerConfig;
use Illuminate\Http\Client\Factory;
use React\EventLoop\StreamSelectLoop;
use React\Http\Message\ServerRequest;
use React\Stream\ThroughStream;

it('sets both forwarded publish windows from a valid hint and keeps defaults for other hints', function (string $hint, int $acceptMs, ?int $answerMs) {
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

        return $status === null ? Factory::failedConnection('Operation timed out') : Factory::response([], $status);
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
