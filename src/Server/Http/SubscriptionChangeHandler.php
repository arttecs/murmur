<?php

namespace Arttecs\Murmur\Server\Http;

use Arttecs\Murmur\Contracts\SubscriptionAuthorizer;
use Arttecs\Murmur\Exceptions\InvalidToken;
use Arttecs\Murmur\Server\Auth\ControlCredential;
use Arttecs\Murmur\Server\Auth\Grant;
use Arttecs\Murmur\Server\ChangeResult;
use Arttecs\Murmur\Server\ErrorReporter;
use Arttecs\Murmur\Server\Metrics;
use Arttecs\Murmur\Server\ServerConfig;
use Arttecs\Murmur\Server\SubscriptionRegistry;
use Arttecs\Murmur\Server\Topic;
use Closure;
use Psr\Http\Message\ResponseInterface;
use Psr\Http\Message\ServerRequestInterface;
use React\Http\Message\Response;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;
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
    /**
     * Share the server's configuration, authorizer and registry.
     *
     * @param  Closure(): bool  $accepting
     */
    public function __construct(
        /** Server limits and signing secret. */
        protected ServerConfig $config,
        /** Locally owned streams. */
        protected SubscriptionRegistry $registry,
        /** Authorizer for requested changes. */
        protected SubscriptionAuthorizer $authorizer,
        /** Whether the server accepts requests. */
        protected Closure $accepting,
        /** Counters for response statuses. */
        protected ?Metrics $metrics = null,
    ) {}

    /**
     * Validate the request before starting authorization.
     */
    public function __invoke(ServerRequestInterface $request): ResponseInterface|PromiseInterface
    {
        $response = $this->handle($request);
        $count = function (ResponseInterface $response): ResponseInterface {
            $this->metrics?->increment('murmur_subscription_changes_total', labels: ['status' => (string) $response->getStatusCode()]);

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
            return new Response(401, $headers);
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

            if (! is_int($rev) || $rev < 1) {
                return new Response(400, $headers);
            }

            $subscription = SubscriptionRequest::fromBody($body, $request, $this->config);
            if ($subscription === null) {
                return new Response(400, $headers);
            }

            if (! $this->registry->owns($credential['node'])) {
                return (new ChangeResult(404, ['error' => 'connection_not_found']))->response($headers);
            }

            return $this->authorize($credential['handle'], $rev, $subscription, $headers);
        });
    }

    /**
     * Authorize the requested topics, with cancellation propagated to pending calls.
     */
    protected function authorize(string $handle, int $rev, SubscriptionRequest $subscription, array $headers): PromiseInterface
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

        return $decision->promise()->then(function (?array $grants) use ($handle, $rev, $topics, $headers): ResponseInterface {
            if ($grants === null || ! ($this->accepting)()) {
                return new Response(503, $headers);
            }

            $now = microtime(true);
            if (array_filter($grants, fn (Grant $grant): bool => $grant->expiresAt <= $now) !== []) {
                return (new ChangeResult(422, ['error' => 'invalid_token']))->response($headers);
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
}
