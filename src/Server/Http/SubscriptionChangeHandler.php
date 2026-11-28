<?php

namespace Arttecs\Murmur\Server\Http;

use Arttecs\Murmur\Contracts\SubscriptionAuthorizer;
use Arttecs\Murmur\Contracts\SubscriptionRelay;
use Arttecs\Murmur\Exceptions\InvalidToken;
use Arttecs\Murmur\Server\Auth\ControlCredential;
use Arttecs\Murmur\Server\Auth\Grant;
use Arttecs\Murmur\Server\ChangeResult;
use Arttecs\Murmur\Server\ErrorReporter;
use Arttecs\Murmur\Server\Metrics;
use Arttecs\Murmur\Server\RateLimiter;
use Arttecs\Murmur\Server\Relay\RecentKeys;
use Arttecs\Murmur\Server\Relay\RedisSubscriptionRelay;
use Arttecs\Murmur\Server\ServerConfig;
use Arttecs\Murmur\Server\SubscriptionRegistry;
use Arttecs\Murmur\Server\Topic;
use Closure;
use InvalidArgumentException;
use Psr\Http\Message\ResponseInterface;
use Psr\Http\Message\ServerRequestInterface;
use React\Http\Message\Response;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;
use React\Socket\ConnectionInterface;
use stdClass;
use Throwable;

use function React\Promise\all;
use function React\Promise\resolve;

/**
 * Verify and apply a request to replace a stream's subscriptions.
 *
 * @internal
 */
class SubscriptionChangeHandler
{
    /** Rate buckets for handles owned by other nodes. */
    protected RateLimiter $relayLimiter;

    /** Handles confirmed absent by their owner. */
    protected RecentKeys $deadHandles;

    /** Nodes reported to have no subscriber. */
    protected RecentKeys $deadNodes;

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
     */
    public function __construct(
        protected ServerConfig $config,
        protected SubscriptionRegistry $registry,
        protected SubscriptionAuthorizer $authorizer,
        protected Closure $accepting,
        protected ?Metrics $metrics = null,
        protected ?SubscriptionRelay $relay = null,
    ) {
        $this->relayLimiter = new RateLimiter($config->subscriptionChangesPerMinute);
        $this->deadHandles = new RecentKeys;
        $this->deadNodes = new RecentKeys;
    }

    /**
     * Validate the request before starting authorization.
     */
    public function __invoke(ServerRequestInterface $request, ConnectionInterface $client): ResponseInterface|PromiseInterface
    {
        $response = $this->handle($request);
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
    protected function handle(ServerRequestInterface $request): ResponseInterface|PromiseInterface
    {
        $headers = Cors::headers($request, $this->config);
        if ($headers === false) {
            return Cors::refusal();
        }

        $bearer = $request->getHeaderLine('Authorization');
        $credential = preg_match('/\ABearer +(\S+)\z/i', $bearer, $match)
            ? ControlCredential::verify($this->config->secret, $match[1])
            : null;

        if ($credential === null) {
            return new Response(401, $headers + ['WWW-Authenticate' => 'Bearer']);
        }

        if (! ($this->accepting)()) {
            return new Response(503, $headers);
        }

        return RequestBody::then($request, $this->config->maxSubscriptionBytes, function (string|false|null $body) use ($request, $credential, $headers): ResponseInterface|PromiseInterface {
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
                return $this->forward($credential['node'], $credential['handle'], $rev, $subscription, $headers);
            }

            $handle = $credential['handle'];
            $rejection = $this->registry->admit($handle, $rev, hrtime(true) / 1e9);

            return $rejection?->response($headers) ?? $this->authorize($handle, $rev, $subscription, $headers);
        });
    }

    /**
     * Authorize the requested topics, with cancellation propagated to pending calls.
     */
    protected function authorize(string $handle, int $rev, SubscriptionRequest $subscription, array $headers, ?string $node = null): PromiseInterface
    {
        $topics = array_values(array_unique($subscription->topics));
        $tokens = array_values(array_unique($subscription->tokens));
        $checkedTopics = $topics;

        if ($tokens === []) {
            $checkedTopics = array_values(array_filter($topics, fn (string $topic): bool => ! Topic::isPrivate($topic)));
            $tokens = $checkedTopics === [] ? [] : [null];
        }

        $authorization = all(array_map(
            fn (?string $token): PromiseInterface => resolve(null)->then(fn () => $this->authorizer->authorize($token, $checkedTopics)),
            $tokens,
        ));
        $decision = new Deferred(function (callable $resolve) use ($authorization): void {
            $resolve(null);
            $authorization->cancel();
        });
        $authorization->then($decision->resolve(...), $decision->reject(...));

        return $decision->promise()->then(function (?array $grants) use ($handle, $rev, $topics, $headers, $node): ResponseInterface|PromiseInterface {
            if ($grants === null || ! ($this->accepting)()) {
                return new Response(503, $headers);
            }

            $now = microtime(true);
            if (array_filter($grants, fn (Grant $grant): bool => $grant->expiresAt <= $now) !== []) {
                return (new ChangeResult(422, ['error' => 'invalid_token']))->response($headers);
            }

            if ($node !== null) {
                return $this->send($node, $handle, $rev, $topics, $grants, $headers);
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
    protected function forward(string $node, string $handle, int $rev, SubscriptionRequest $subscription, array $headers): ResponseInterface|PromiseInterface
    {
        $now = hrtime(true) / 1e9;
        $key = $node.'.'.$handle;
        $retry = $this->relayLimiter->attempt($key, $now);
        if ($retry !== null) {
            return (new ChangeResult(429, retryAfter: $retry))->response($headers);
        }

        if ($this->deadHandles->has($key, $now) || $this->deadNodes->has($node, $now) || $this->pending >= 1000 || $this->relay === null) {
            return $this->unanswered()->response($headers);
        }

        $this->pending++;

        return $this->authorize($handle, $rev, $subscription, $headers, $node)->finally(function (): void {
            $this->pending--;
        });
    }

    /**
     * Forward checked coverage and render the owning node's response.
     *
     * At most twice the topic limit can survive as spare coverage on the owner.
     * Include all requested coverage and those highest-expiry spare candidates.
     */
    protected function send(string $node, string $handle, int $rev, array $topics, array $grants, array $headers): PromiseInterface
    {
        $coverage = [];
        foreach ($grants as $grant) {
            foreach ($grant->topics as $topic) {
                $coverage[$topic] = max($coverage[$topic] ?? 0, $grant->expiresAt);
            }
        }
        $active = array_intersect_key($coverage, array_flip($topics));
        $spare = array_diff_key($coverage, $active);
        arsort($spare);
        $coverage = array_intersect_key($coverage, $active + array_slice($spare, 0, 2 * $this->config->maxTopicsPerConnection, true));
        $wire = [];
        foreach ($coverage as $topic => $expiry) {
            $wire[] = ['topics' => [(string) $topic], 'expires_at' => $expiry];
        }
        $request = ['handle' => $handle, 'rev' => $rev, 'topics' => $topics, 'grants' => $wire];
        $timeout = $this->config->relayTimeoutSeconds;
        $start = hrtime(true) / 1e9;

        $observe = function (string $outcome) use ($node): void {
            if ($outcome === 'unreachable') {
                $this->deadNodes->remember($node, hrtime(true) / 1e9 + 5);
            } else {
                $this->metrics?->increment('murmur_relay_timeouts_total');
            }
        };

        return resolve(null)->then(fn () => $this->relay instanceof RedisSubscriptionRelay
            ? $this->relay->sendObserved($node, $request, $timeout, $observe)
            : $this->relay->send($node, $request, $timeout))
            ->catch(fn () => null)
            ->then(function (mixed $reply) use ($node, $handle, $start, $timeout, $headers): ResponseInterface {
                $result = is_array($reply) ? ChangeResult::fromArray($reply) : null;
                if ($result === null) {
                    if (! ($this->relay instanceof RedisSubscriptionRelay) && hrtime(true) / 1e9 - $start >= $timeout) {
                        $this->metrics?->increment('murmur_relay_timeouts_total');
                    }

                    return $this->unanswered()->response($headers);
                }

                $this->metrics?->increment('murmur_subscription_changes_served_total', labels: ['path' => 'relay']);
                if ($result->status === 404 && ($result->body['error'] ?? null) === 'connection_not_found') {
                    $this->deadHandles->remember($node.'.'.$handle);
                }

                return $result->response($headers);
            });
    }

    /** Validate a remote request before admitting and applying it on the owner. */
    public function receive(array $request): array
    {
        $handle = $request['handle'] ?? null;
        $rev = $request['rev'] ?? null;
        $topics = $request['topics'] ?? null;
        $wire = $request['grants'] ?? null;
        $limit = $this->config->maxTopicsPerConnection;
        if (count($request) !== 4 || ! is_string($handle) || strlen($handle) !== 32 || preg_match('/\A[0-9a-f]{32}\z/', $handle) !== 1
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
            if (! is_array($grant) || count($grant) !== 2 || ! $this->validTopics($covered, $remaining) || ! is_int($expiry) || $expiry < 1) {
                throw new InvalidArgumentException('Malformed relayed subscription coverage.');
            }

            $remaining -= count($covered);
            $grants[] = new Grant($covered, $expiry);
        }

        if (! ($this->accepting)()) {
            return (new ChangeResult(503))->toArray();
        }

        return ($this->registry->admit($handle, $rev, hrtime(true) / 1e9)
            ?? $this->registry->apply($handle, $rev, $topics, $grants, microtime(true)))->toArray();
    }

    /** Check a bounded, nonempty list of valid topic names. */
    protected function validTopics(mixed $topics, int $limit): bool
    {
        return is_array($topics) && $topics !== [] && array_is_list($topics) && count($topics) <= $limit
            && array_filter($topics, fn (mixed $topic): bool => is_string($topic) && Topic::isValid($topic)) === $topics;
    }

    /** Count and return a change that needs a client reconnect. */
    protected function unanswered(): ChangeResult
    {
        $this->metrics?->increment('murmur_subscription_changes_served_total', labels: ['path' => 'unanswered']);

        return new ChangeResult(404, ['error' => 'connection_not_found']);
    }
}
