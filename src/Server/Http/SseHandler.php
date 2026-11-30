<?php

namespace Arttecs\Murmur\Server\Http;

use Arttecs\Murmur\Contracts\EventLog;
use Arttecs\Murmur\Contracts\SubscriptionAuthorizer;
use Arttecs\Murmur\Exceptions\InvalidToken;
use Arttecs\Murmur\Server\Auth\Grant;
use Arttecs\Murmur\Server\Connection;
use Arttecs\Murmur\Server\ErrorReporter;
use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\Hub;
use Arttecs\Murmur\Server\Log\RedisEventLog;
use Arttecs\Murmur\Server\Metrics;
use Arttecs\Murmur\Server\Replay;
use Arttecs\Murmur\Server\ServerConfig;
use Arttecs\Murmur\Server\Sse\Frame;
use Arttecs\Murmur\Server\SubscriptionExpiry;
use Arttecs\Murmur\Server\SubscriptionRegistry;
use Closure;
use Psr\Http\Message\ResponseInterface;
use Psr\Http\Message\ServerRequestInterface;
use React\EventLoop\LoopInterface;
use React\Http\Message\Response;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;
use React\Socket\Connection as TcpConnection;
use React\Socket\ConnectionInterface;
use React\Stream\ThroughStream;
use Throwable;

use function React\Promise\all;
use function React\Promise\resolve;

/**
 * Authorize and stream an SSE subscription.
 *
 * @internal
 */
class SseHandler
{
    /**
     * Create an SSE handler that shares the server's hub, log, and loop.
     *
     * @param  Closure(): bool  $accepting
     * @param  ?SubscriptionRegistry  $registry  Registry for streams that allow live changes.
     * @param  (Closure(ResponseInterface, string, ConnectionInterface): ResponseInterface)|null  $finishResponse
     */
    public function __construct(
        protected ServerConfig $config,
        protected EventLog $log,
        protected Hub $hub,
        protected LoopInterface $loop,
        protected SubscriptionAuthorizer $authorizer,
        protected Closure $accepting,
        protected ?Metrics $metrics = null,
        protected ?SubscriptionRegistry $registry = null,
        protected ?Closure $finishResponse = null,
    ) {}

    /**
     * Validate a subscription and wait for the authorizer's decision.
     *
     * @return ResponseInterface|PromiseInterface<ResponseInterface>
     */
    public function __invoke(ServerRequestInterface $request, ConnectionInterface $client): ResponseInterface|PromiseInterface
    {
        $route = $request->getMethod().' /sse';
        $finish = fn (ResponseInterface $response): ResponseInterface => $this->finish($response, $route, $client);
        $headers = Cors::headers($request, $this->config);

        if ($headers === false) {
            return $finish(Cors::refusal());
        }

        $version = $request->getProtocolVersion();
        $direct = $this->finishResponse !== null && $client::class === TcpConnection::class
            && ! $client->unix && ! $client->encryptionEnabled && is_resource($client->stream)
            && $this->isPlainTcpStream($client->stream)
            && ! $request->hasHeader('Expect') && in_array($version, ['1.0', '1.1'], true) ? $version : null;

        $response = null;
        if ($direct !== null) {
            static $releaseResponse;
            $releaseResponse ??= static function (callable $resolve): void {
                $resolve(new Response(200));
            };
            $response = new Deferred($releaseResponse);
        }

        $work = $this->process($request, $client, $headers, $direct, $route);
        if ($work instanceof ResponseInterface) {
            return $finish($work);
        }

        if ($response === null) {
            return $work->then($finish, fn (Throwable $error): ResponseInterface => $finish($this->failed($client, $error)));
        }

        if (! $client->isWritable()) {
            $work->cancel();

            return $finish(new Response(500));
        }

        $cancel = static fn () => $work->cancel();
        $client->on('close', $cancel);
        $work->then(
            static function (?ResponseInterface $result) use ($response, $finish, $client, $cancel): void {
                $client->removeListener('close', $cancel);
                if ($result !== null) {
                    $response->resolve($finish($result));
                }
            },
            function (Throwable $error) use ($response, $finish, $client, $cancel): void {
                $client->removeListener('close', $cancel);
                $response->resolve($finish($this->failed($client, $error)));
            },
        );

        return $response->promise();
    }

    /**
     * Parse and authorize an SSE request. A null result indicates that the writer owns the response.
     *
     * @param  array<string, string>  $headers
     * @return ResponseInterface|PromiseInterface<ResponseInterface|null>
     */
    private function process(ServerRequestInterface $request, ConnectionInterface $client, array $headers, ?string $direct, string $route): ResponseInterface|PromiseInterface
    {
        if ($request->getMethod() === 'GET') {
            $subscription = SubscriptionRequest::fromQuery($request, $this->config);

            return $subscription === null ? new Response(400, $headers) : $this->open($subscription, $client, $headers, $direct, $route);
        }

        if (! ($this->accepting)()) {
            return new Response(503, $headers);
        }

        return RequestBody::then($request, $this->config->maxSubscriptionBytes, function (string|false|null $body) use ($request, $client, $headers, $direct, $route): ResponseInterface|PromiseInterface {
            if ($body === false) {
                return new Response(413, $headers + ['Connection' => 'close']);
            }

            $subscription = $body === null ? null : SubscriptionRequest::fromBody($body, $request, $this->config);

            return $subscription === null ? new Response(400, $headers) : $this->open($subscription, $client, $headers, $direct, $route);
        });
    }

    /** Finish a normal SSE response and clear its request deadline. */
    private function finish(ResponseInterface $response, string $route, ConnectionInterface $client): ResponseInterface
    {
        return $this->finishResponse === null ? $response : ($this->finishResponse)($response, $route, $client);
    }

    /** Report failures while the HTTP connection can still receive its response. */
    private function failed(ConnectionInterface $client, Throwable $error): ResponseInterface
    {
        if ($client->isWritable()) {
            ErrorReporter::report($error);
        }

        return new Response(500);
    }

    /** Verify that the resource is an unencrypted non-blocking TCP socket. */
    private function isPlainTcpStream($stream): bool
    {
        $metadata = stream_get_meta_data($stream);

        return in_array($metadata['stream_type'], ['tcp_socket', 'tcp_socket/ssl'], true)
            && ! $metadata['blocked'] && ! isset($metadata['crypto']);
    }

    /**
     * Authorize and open a stream from a validated subscription.
     *
     * @param  array<string, string>  $headers
     * @return PromiseInterface<ResponseInterface>
     */
    protected function open(SubscriptionRequest $subscription, ConnectionInterface $client, array $headers, ?string $direct, string $route): PromiseInterface
    {
        $topics = $subscription->topics;
        $tokens = $subscription->tokens;

        $authorization = all(array_map(
            fn (?string $token): PromiseInterface => resolve(null)->then(fn () => $this->authorizer->authorize($token, $topics)->then(
                fn (Grant $grant): Grant => $token === null && $grant->member !== null ? new Grant($grant->topics, $grant->expiresAt) : $grant,
            )),
            $tokens === [] ? [null] : array_values(array_unique($tokens)),
        ));

        $decision = new Deferred(function (callable $resolve) use ($authorization): void {
            $resolve(null);
            $authorization->cancel();
        });
        $authorization->then($decision->resolve(...), $decision->reject(...));

        return $decision->promise()->then(function (?array $grants) use ($client, $headers, $topics, $subscription, $direct, $route): ?ResponseInterface {
            if ($grants === null || ! $client->isWritable() || ! ($this->accepting)()) {
                return new Response(503, $headers);
            }

            $now = time();

            if (array_filter($grants, fn (Grant $grant): bool => $grant->expiresAt <= $now) !== []) {
                return new Response(401, $headers);
            }

            [, $denied, $expiresAt, $members] = SubscriptionRegistry::coverage($topics, $grants, $this->config->presenceMaxMemberBytes);

            if ($denied !== []) {
                return new Response(403, $headers);
            }

            if ($this->hub->connectionCount() >= $this->config->maxConnections) {
                return new Response(503, $headers);
            }

            return $this->subscribe($client, $headers, $topics, $subscription->fresh, $subscription->connectionId, $subscription->cursor, $expiresAt, $grants, $members, $direct, $route);
        })->catch(function (Throwable $error) use ($headers): ResponseInterface {
            if ($error instanceof InvalidToken) {
                return new Response(401, $headers);
            }

            ErrorReporter::report($error);

            return new Response(500, $headers);
        });
    }

    /**
     * Attach the authorized connection and schedule initial frames after the body is piped.
     *
     * @param  array<string, string>  $headers
     * @param  list<string>  $topics
     * @param  list<string>  $fresh
     */
    protected function subscribe(
        ConnectionInterface $client,
        array $headers,
        array $topics,
        array $fresh,
        ?string $id,
        ?EventId $cursor,
        ?int $expiresAt,
        array $grants,
        array $members,
        ?string $direct,
        string $route,
    ): ?ResponseInterface {
        if ($cursor !== null) {
            $this->metrics?->increment('murmur_replays_total');
        }

        $stream = $direct === null
            ? new ThroughStream
            : new DirectSseWriter($client, $this->loop, $direct === '1.1', $this->config->maxBufferBytes);

        try {
            $connection = new HeldConnection($stream, $this->config->maxBufferBytes, $cursor, $this->metrics, $id, $this->loop);

            $this->hub->attach($connection, $topics, $members);
            if ($direct === null) {
                $connection->onClose(static function () use ($client): void {
                    if ($client->isWritable()) {
                        $client->close();
                    }
                });
            }

            $endStream = fn (string $reason) => $this->endStream($connection, $client, $reason);

            $expire = fn () => $this->endStream($connection, $client, 'expired');
            $control = $this->registry?->register($connection, $topics, $grants, $expire);

            if ($this->registry === null && $expiresAt !== null) {
                $expiry = new SubscriptionExpiry($this->loop, $expire);
                $connection->onClose(fn () => $expiry->schedule(null));
                $expiry->schedule($expiresAt);
            }

            $nonFresh = $fresh === [] ? $topics : array_diff($topics, $fresh);
            $snapshot = $this->replay($connection, $cursor, $cursor === null ? [] : array_values($nonFresh));
            $hasNonFreshTopics = $nonFresh !== [];

            $this->loop->futureTick(function () use ($connection, $snapshot, $endStream, $fresh, $control, $hasNonFreshTopics): void {
                if ($connection->isClosed()) {
                    return;
                }

                $connection->sendImmediately(Frame::retry($this->config->retryMs));

                if ($connection->isClosed()) {
                    return;
                }

                $connection->sendImmediately(Frame::connected($connection->id, $this->config->heartbeatSeconds, $control, $this->hub->supportsPresence(), $this->config->clientEvents));

                if ($connection->isClosed()) {
                    return;
                }

                $snapshot->then(function (?Replay $replay) use ($connection, $endStream, $fresh, $hasNonFreshTopics): void {
                    if ($replay === null) {
                        $endStream('error');

                        return;
                    }

                    $connection->release($replay, $fresh, $hasNonFreshTopics);
                })->catch(function (Throwable $error) use ($endStream): void {
                    $this->reportReplayFailure($error);
                    $endStream('error');
                });
            });

            $response = new Response(200, $headers + [
                'Content-Type' => 'text/event-stream',
                'Cache-Control' => 'no-cache',
                'X-Accel-Buffering' => 'no',
                'Connection' => 'close',
            ], $direct === null ? $stream : '');

            if ($stream instanceof DirectSseWriter) {
                $stream->start($this->finish($response, $route, $client));

                return null;
            }

            return $response;
        } catch (Throwable $error) {
            if ($stream instanceof DirectSseWriter) {
                if (isset($connection)) {
                    $connection->close('error');
                } else {
                    $stream->close();
                }
            }

            throw $error;
        }
    }

    /**
     * Snapshot the log tail and request replay for the selected topics.
     *
     * @param  list<string>  $topics
     * @return PromiseInterface<Replay|null>
     */
    protected function replay(HeldConnection $connection, ?EventId $cursor, array $topics): PromiseInterface
    {
        $snapshot = $cursor === null && $this->log instanceof RedisEventLog
            ? $this->log->tailAfterAttach()
            : resolve(null)->then(fn () => $this->log->since(
                $cursor ?? new EventId(0, 0),
                $topics,
                $this->config->maxReplayEvents,
                fn (Event $event): bool => ! $event->excludes($connection->id) && $this->hub->allowsEvent($event),
            ));
        $replay = $snapshot->catch(function (Throwable $error) use ($connection): ?Replay {
            if (! $connection->isClosed()) {
                $this->reportReplayFailure($error);
            }

            return null;
        });
        $connection->onClose($replay->cancel(...));

        return $replay;
    }

    /**
     * Count and report a failure while preparing or releasing a subscription.
     */
    protected function reportReplayFailure(Throwable $error): void
    {
        $this->metrics?->increment('murmur_replay_failures_total');
        ErrorReporter::report($error);
    }

    /**
     * End the response and give the socket one second to flush before closing it.
     */
    protected function endStream(Connection $connection, ConnectionInterface $client, string $reason): void
    {
        if ($connection->isClosed()) {
            return;
        }

        $timer = $this->loop->addTimer(1.0, $client->close(...));
        $client->once('close', fn () => $this->loop->cancelTimer($timer));
        $connection->end(reason: $reason);
    }
}
