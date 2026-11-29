<?php

namespace Arttecs\Murmur\Server\Http;

use Arttecs\Murmur\Contracts\SubscriptionAuthorizer;
use Arttecs\Murmur\Contracts\SubscriptionRelay;
use Arttecs\Murmur\Exceptions\InvalidToken;
use Arttecs\Murmur\Server\Auth\ControlCredential;
use Arttecs\Murmur\Server\Auth\Grant;
use Arttecs\Murmur\Server\Auth\Member;
use Arttecs\Murmur\Server\ChangeResult;
use Arttecs\Murmur\Server\ErrorReporter;
use Arttecs\Murmur\Server\Metrics;
use Arttecs\Murmur\Server\RateLimiter;
use Arttecs\Murmur\Server\Relay\RecentKeys;
use Arttecs\Murmur\Server\Relay\RelayEnvelope;
use Arttecs\Murmur\Server\ServerConfig;
use Arttecs\Murmur\Server\SubscriptionRegistry;
use Arttecs\Murmur\Server\Topic;
use Closure;
use InvalidArgumentException;
use Psr\Http\Message\ResponseInterface;
use Psr\Http\Message\ServerRequestInterface;
use React\EventLoop\Loop;
use React\EventLoop\LoopInterface;
use React\Http\Message\Response;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;
use React\Promise\Timer\TimeoutException;
use React\Socket\ConnectionInterface;
use stdClass;
use Throwable;

use function React\Promise\all;
use function React\Promise\resolve;
use function React\Promise\Timer\timeout;

/**
 * Verify and apply a request to replace a stream's subscriptions.
 *
 * @internal
 */
class SubscriptionChangeHandler
{
    /** Rate buckets for handles owned by other nodes. */
    protected RateLimiter $relayLimiter;

    /** Node-wide budget for outbound relay traffic. */
    protected RateLimiter $relayBudget;

    /** Handles confirmed absent by their owner. */
    protected RecentKeys $deadHandles;

    /** Signs and verifies messages exchanged with other nodes. */
    protected RelayEnvelope $envelope;

    /** Nodes reported to have no subscriber. */
    protected RecentKeys $deadNodes;

    /** Senders whose authenticated validation errors were reported recently. */
    protected RecentKeys $invalidSenders;

    /** Remote changes currently authorizing or awaiting a reply. */
    protected int $pending = 0;

    /**
     * Share the server's configuration, authorizer and registry.
     *
     * @param  Closure(): bool  $accepting  Whether the server accepts requests.
     * @param  ServerConfig  $config  Server limits and signing secret.
     * @param  SubscriptionRegistry  $registry  Locally owned streams.
     * @param  SubscriptionAuthorizer  $authorizer  Authorizer for requested changes.
     * @param  ?Metrics  $metrics  Counters for response statuses.
     * @param  ?SubscriptionRelay  $relay  Transport for remote changes.
     * @param  int  $relayTableCapacity  Maximum entries in each relay lookup table.
     * @param  ?LoopInterface  $loop  Loop that schedules relay deadlines.
     */
    public function __construct(
        protected ServerConfig $config,
        protected SubscriptionRegistry $registry,
        protected SubscriptionAuthorizer $authorizer,
        protected Closure $accepting,
        protected ?Metrics $metrics = null,
        protected ?SubscriptionRelay $relay = null,
        int $relayTableCapacity = 10000,
        protected ?LoopInterface $loop = null,
        protected ?WhisperHandler $whisper = null,
    ) {
        $this->envelope = new RelayEnvelope($config->secret);
        $this->relayLimiter = new RateLimiter($config->subscriptionChangesPerMinute, $relayTableCapacity);
        $this->relayBudget = new RateLimiter($config->relaySendsPerMinute, 1);
        $this->deadHandles = new RecentKeys($relayTableCapacity);
        $this->deadNodes = new RecentKeys($relayTableCapacity);
        $this->invalidSenders = new RecentKeys($relayTableCapacity);
    }

    /**
     * Validate the request before starting authorization.
     */
    public function __invoke(ServerRequestInterface $request, ConnectionInterface $client): ResponseInterface|PromiseInterface
    {
        $response = $this->handle($request, $client);
        $count = function (ResponseInterface $response) use ($client): ResponseInterface {
            if ($client->isWritable()) {
                $this->metrics?->increment('murmur_subscription_changes_total', labels: ['status' => (string) $response->getStatusCode()]);
            }

            return $response;
        };

        return $response instanceof PromiseInterface ? $response->then($count) : $count($response);
    }

    /**
     * Verify the credential, parse the body and resolve the change.
     */
    protected function handle(ServerRequestInterface $request, ConnectionInterface $client): ResponseInterface|PromiseInterface
    {
        $headers = Cors::headers($request, $this->config);
        if ($headers === false) {
            return Cors::refusal();
        }

        $credential = ControlCredential::fromAuthorization($this->config->secret, $request->getHeaderLine('Authorization'));

        if ($credential === null) {
            return new Response(401, $headers + ['WWW-Authenticate' => 'Bearer']);
        }

        if (! ($this->accepting)()) {
            return new Response(503, $headers);
        }

        return RequestBody::then($request, $this->config->maxSubscriptionBytes, function (string|false|null $body) use ($request, $credential, $headers, $client): ResponseInterface|PromiseInterface {
            if ($body === false) {
                return new Response(413, $headers + ['Connection' => 'close']);
            }

            $input = $body === null ? null : json_decode($body);
            $rev = $input instanceof stdClass ? ($input->rev ?? null) : null;

            if (! is_int($rev) || $rev < 1 || $rev > 9_007_199_254_740_991) {
                return new Response(400, $headers);
            }

            $subscription = SubscriptionRequest::fromChange($input, $request, $this->config);
            if ($subscription === null) {
                return new Response(400, $headers);
            }

            if (! $this->registry->owns($credential['node'])) {
                return $this->forward($credential['node'], $credential['handle'], $rev, $subscription, $headers, $client);
            }

            $handle = $credential['handle'];
            $rejection = $this->registry->admit($handle, $rev, hrtime(true) / 1e9);

            return resolve($rejection?->response($headers) ?? $this->authorize($handle, $rev, $subscription, $headers))
                ->then(fn (ResponseInterface $response): ResponseInterface => $this->countPath('local', $response, $client));
        });
    }

    /**
     * Authorize the requested topics, with cancellation propagated to pending calls.
     */
    protected function authorize(string $handle, int $rev, SubscriptionRequest $subscription, array $headers, ?string $node = null, ?ConnectionInterface $client = null): PromiseInterface
    {
        $topics = array_values(array_unique($subscription->topics));
        $tokens = array_values(array_unique($subscription->tokens));
        $checkedTopics = $topics;

        if ($tokens === []) {
            $checkedTopics = array_values(array_filter($topics, fn (string $topic): bool => ! Topic::requiresToken($topic)));
            $tokens = $checkedTopics === [] ? [] : [null];
        }

        $authorization = all(array_map(
            fn (?string $token): PromiseInterface => resolve(null)->then(fn () => $this->authorizer->authorize($token, $checkedTopics)->then(
                fn (Grant $grant): Grant => $token === null && $grant->member !== null ? new Grant($grant->topics, $grant->expiresAt) : $grant,
            )),
            $tokens,
        ));
        $decision = new Deferred(function (callable $resolve) use ($authorization): void {
            $resolve(null);
            $authorization->cancel();
        });
        $authorization->then($decision->resolve(...), $decision->reject(...));

        return $decision->promise()->then(function (?array $grants) use ($handle, $rev, $topics, $headers, $node, $client): ResponseInterface|PromiseInterface {
            if ($grants === null || ! ($this->accepting)()) {
                return new Response(503, $headers);
            }

            $now = microtime(true);
            if (array_filter($grants, fn (Grant $grant): bool => $grant->expiresAt <= $now) !== []) {
                return (new ChangeResult(422, ['error' => 'invalid_token']))->response($headers);
            }

            if ($node !== null) {
                return $this->send($node, $handle, $rev, $topics, $grants, $headers, $client);
            }

            return $this->registry->apply($handle, $rev, $topics, $grants, $now)->response($headers);
        })->catch(function (Throwable $error) use ($headers): ResponseInterface {
            if ($error instanceof InvalidToken) {
                return (new ChangeResult(422, ['error' => 'invalid_token']))->response($headers);
            }

            ErrorReporter::report($error);

            return new Response(500, $headers);
        });
    }

    /** Enforce local relay limits before authorizing a remote change. */
    protected function forward(string $node, string $handle, int $rev, SubscriptionRequest $subscription, array $headers, ConnectionInterface $client): ResponseInterface|PromiseInterface
    {
        $now = hrtime(true) / 1e9;
        $key = $node.'.'.$handle;
        $retry = $this->relayLimiter->attempt($key, $now);
        if ($retry !== null) {
            return (new ChangeResult(429, retryAfter: $retry))->response($headers);
        }

        if ($this->deadHandles->has($key, $now) || $this->deadNodes->has($node, $now) || $this->pending >= 1000 || $this->relay === null) {
            return $this->countPath('unanswered', $this->notFound()->response($headers), $client);
        }

        if ($this->relayBudget->attempt('relay', $now) !== null) {
            return $this->countPath('unanswered', $this->notFound()->response($headers), $client);
        }

        $this->pending++;

        return $this->authorize($handle, $rev, $subscription, $headers, $node, $client)->finally(function (): void {
            $this->pending--;
        });
    }

    /**
     * Forward checked coverage and render the owning node's response.
     *
     * At most twice the topic limit can survive as spare coverage on the owner.
     * Include all requested coverage and those highest-expiry spare candidates.
     */
    protected function send(string $node, string $handle, int $rev, array $topics, array $grants, array $headers, ConnectionInterface $client): PromiseInterface
    {
        $coverage = [];
        $members = [];
        foreach ($grants as $grant) {
            foreach ($grant->topics as $topic) {
                if (Topic::isPresence($topic)) {
                    if ($grant->member === null) {
                        continue;
                    }
                    try {
                        $claim = $grant->member->claim($this->config->presenceMaxMemberBytes);
                        if (isset($members[$topic]) && $members[$topic]->id !== $claim->id) {
                            continue;
                        }

                        $members[$topic] ??= $claim;
                    } catch (InvalidArgumentException) {
                        continue;
                    }
                }
                $coverage[$topic] = max($coverage[$topic] ?? 0, $grant->expiresAt);
            }
        }
        $active = array_intersect_key($coverage, array_flip($topics));
        $spare = array_diff_key($coverage, $active);
        arsort($spare);
        $coverage = array_intersect_key($coverage, $active + array_slice($spare, 0, 2 * $this->config->maxTopicsPerConnection, true));
        $wire = [];
        foreach ($coverage as $topic => $expiry) {
            $wire[] = ['topics' => [(string) $topic], 'expires_at' => $expiry]
                + (isset($members[$topic]) ? ['member' => json_encode($members[$topic], JSON_THROW_ON_ERROR)] : []);
        }
        $request = $this->envelope->request($this->registry->node, $node, ['handle' => $handle, 'rev' => $rev, 'topics' => $topics, 'grants' => $wire]);
        $timeout = $this->config->relayTimeoutSeconds;

        if (! $this->relay->healthy()) {
            return resolve($this->countPath('unanswered', $this->notFound()->response($headers), $client));
        }

        $loop = $this->loop ?? Loop::get();
        $late = false;
        $mark = $loop->addTimer($timeout * 0.9, function () use (&$late): void {
            $late = true;
        });

        return timeout(resolve(null)->then(fn () => $this->relay->send($node, $request, $timeout)), $timeout + 0.01, $this->loop)
            ->catch(fn (Throwable $error) => $error instanceof TimeoutException ? false : null)
            ->then(function (mixed $reply) use ($node, $handle, $loop, $mark, &$late, $headers, $request, $client): ResponseInterface {
                $loop->cancelTimer($mark);
                $verified = is_array($reply) ? $this->envelope->verifyReply($request, $reply) : null;
                $result = $verified === null ? null : ChangeResult::fromArray($verified);
                if ($result === null) {
                    if ($reply === false || $late) {
                        $this->metrics?->increment('murmur_relay_timeouts_total');
                    } elseif ($reply === null && $client->isWritable()) {
                        $this->deadNodes->remember($node, hrtime(true) / 1e9 + 5);
                    }

                    return $this->countPath('unanswered', $this->notFound()->response($headers), $client);
                }

                if ($result->status === 404 && ($verified['invalid_request'] ?? false) !== true) {
                    $this->deadHandles->remember($node.'.'.$handle);
                }

                return $this->countPath('relay', $result->response($headers), $client);
            });
    }

    /** Validate a remote request before admitting and applying it on the owner. */
    public function receive(array $request): array
    {
        return $this->receiveRequest($request, false);
    }

    /** Allow supervised whisper admission to complete over the worker channel. */
    public function receiveChannel(array $request): array|PromiseInterface
    {
        return $this->receiveRequest($request, true);
    }

    /** Authenticate and dispatch on the relay that delivered the request. */
    protected function receiveRequest(array $request, bool $channel): array|PromiseInterface
    {
        try {
            $payload = $this->envelope->verifyRequest($this->registry->node, $request);
        } catch (Throwable $error) {
            ErrorReporter::report($error);

            throw $error;
        }

        if (($payload['type'] ?? null) === 'whisper' && ($this->whisper === null || (! $channel && $this->whisper->awaitsAdmission()))) {
            return $this->envelope->reply($request, $this->notFound()->toArray() + ['invalid_request' => true]);
        }

        try {
            $result = match ($payload['type'] ?? null) {
                null => $this->applyRelayed($payload),
                'whisper' => $this->whisper->receive($payload),
                default => throw new InvalidArgumentException('Unknown relay request type.'),
            };
        } catch (InvalidArgumentException $error) {
            $now = hrtime(true) / 1e9;
            if (! $this->invalidSenders->has($request['from'], $now)) {
                $this->invalidSenders->remember($request['from'], $now + 60);
                ErrorReporter::report($error);
            }

            return $this->envelope->reply($request, $this->notFound()->toArray() + ['invalid_request' => true]);
        }

        return $result instanceof PromiseInterface
            ? $result->then(fn (ChangeResult $reply): array => $this->envelope->reply($request, $reply->toArray()))
            : $this->envelope->reply($request, $result->toArray());
    }

    /** Validate authenticated request fields and apply the change locally. */
    protected function applyRelayed(array $request): ChangeResult
    {
        $handle = $request['handle'] ?? null;
        $rev = $request['rev'] ?? null;
        $topics = $request['topics'] ?? null;
        $wire = $request['grants'] ?? null;
        $limit = $this->config->maxTopicsPerConnection;
        if (! is_string($handle) || strlen($handle) !== 32 || preg_match('/\A[0-9a-f]{32}\z/', $handle) !== 1
            || ! is_int($rev) || $rev < 1 || $rev > 9_007_199_254_740_991
            || ! $this->validTopics($topics, $limit)
            || ! is_array($wire) || ! array_is_list($wire) || count($wire) > 3 * $limit) {
            throw new InvalidArgumentException('Malformed relayed subscription change.');
        }

        $grants = [];
        $remaining = 3 * $limit;
        foreach ($wire as $grant) {
            $covered = is_array($grant) ? ($grant['topics'] ?? null) : null;
            $expiry = is_array($grant) ? ($grant['expires_at'] ?? null) : null;
            if (! is_array($grant) || ! $this->validTopics($covered, $remaining) || ! is_int($expiry) || $expiry < 1) {
                throw new InvalidArgumentException('Malformed relayed subscription coverage.');
            }

            $remaining -= count($covered);
            $member = array_key_exists('member', $grant)
                ? Member::fromJson($grant['member'], $this->config->presenceMaxMemberBytes)
                : null;
            $grants[] = new Grant($covered, $expiry, $member);
        }

        if (! ($this->accepting)()) {
            return new ChangeResult(503);
        }

        return $this->registry->admit($handle, $rev, hrtime(true) / 1e9)
            ?? $this->registry->apply($handle, $rev, $topics, $grants, microtime(true));
    }

    /** Check a bounded, nonempty list of valid topic names. */
    protected function validTopics(mixed $topics, int $limit): bool
    {
        return is_array($topics) && $topics !== [] && array_is_list($topics) && count($topics) <= $limit
            && array_filter($topics, fn (mixed $topic): bool => is_string($topic) && Topic::isValid($topic)) === $topics;
    }

    /** Count a response only while the HTTP client can receive it. */
    protected function countPath(string $path, ResponseInterface $response, ConnectionInterface $client): ResponseInterface
    {
        if ($client->isWritable()) {
            $this->metrics?->increment('murmur_subscription_changes_served_total', labels: ['path' => $path]);
        }

        return $response;
    }

    /** Return the result that asks the client to reconnect. */
    protected function notFound(): ChangeResult
    {
        return new ChangeResult(404, ['error' => 'connection_not_found']);
    }
}
