<?php

namespace Arttecs\Murmur\Server\Http;

use Arttecs\Murmur\Server\ConnectionId;
use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\ServerConfig;
use Arttecs\Murmur\Server\Topic;
use Psr\Http\Message\ServerRequestInterface;
use stdClass;

/**
 * Hold the validated parameters for opening an SSE stream.
 *
 * @internal
 */
readonly class SubscriptionRequest
{
    /**
     * Create a subscription from validated parameters.
     *
     * @param  list<string>  $topics  The requested topics.
     * @param  list<string>  $tokens  The supplied authorization tokens.
     * @param  list<string>  $fresh  The topics that skip replay.
     * @param  ?string  $connectionId  The optional client-selected connection ID.
     * @param  ?EventId  $cursor  The cursor from which to resume replay.
     */
    protected function __construct(
        public array $topics,
        public array $tokens,
        public array $fresh,
        public ?string $connectionId,
        public ?EventId $cursor,
    ) {}

    /**
     * Parse the existing comma-delimited query parameters.
     */
    public static function fromQuery(ServerRequestInterface $request, ServerConfig $config): ?self
    {
        $query = $request->getQueryParams();

        foreach (['topics', 'token', 'fresh'] as $field) {
            if (isset($query[$field])) {
                $query[$field] = is_string($query[$field]) ? explode(',', $query[$field]) : false;
            }
        }

        return static::validate(
            $query['topics'] ?? [],
            $query['token'] ?? [],
            $query['fresh'] ?? [],
            $query['connection'] ?? null,
            is_string($query['lastEventId'] ?? null) ? $query['lastEventId'] : '',
            $request,
            $config,
        );
    }

    /**
     * Parse the JSON object and reject fields with unexpected types.
     */
    public static function fromBody(string $json, ServerRequestInterface $request, ServerConfig $config): ?self
    {
        $body = json_decode($json);

        if (! $body instanceof stdClass
            || (property_exists($body, 'connection') && ! is_string($body->connection))
            || (property_exists($body, 'lastEventId') && ! is_string($body->lastEventId))) {
            return null;
        }

        return static::validate(
            $body->topics ?? [],
            property_exists($body, 'tokens') ? $body->tokens : [],
            property_exists($body, 'fresh') ? $body->fresh : [],
            $body->connection ?? null,
            $body->lastEventId ?? '',
            $request,
            $config,
        );
    }

    /**
     * Validate the decoded topic and token fields of a live change.
     */
    public static function fromChange(stdClass $body, ServerRequestInterface $request, ServerConfig $config): ?self
    {
        return static::validate(
            $body->topics ?? [],
            property_exists($body, 'tokens') ? $body->tokens : [],
            [],
            null,
            '',
            $request,
            $config,
        );
    }

    /**
     * Apply the shared subscription limits and resolve the replay cursor.
     */
    protected static function validate(
        mixed $topics,
        mixed $tokens,
        mixed $fresh,
        mixed $connection,
        string $cursor,
        ServerRequestInterface $request,
        ServerConfig $config,
    ): ?self {
        if (! is_array($topics) || $topics === [] || count($topics) > $config->maxTopicsPerConnection
            || array_filter($topics, fn (mixed $topic): bool => is_string($topic) && Topic::isValid($topic)) !== $topics
            || ! is_array($tokens) || count($tokens) > $config->maxTopicsPerConnection
            || array_filter($tokens, fn (mixed $token): bool => is_string($token) && $token !== '') !== $tokens
            || ! is_array($fresh)
            || array_filter($fresh, fn (mixed $topic): bool => is_string($topic) && in_array($topic, $topics, true)) !== $fresh
            || ($connection !== null && (! is_string($connection) || ! ConnectionId::isValid($connection)))) {
            return null;
        }

        return new self($topics, $tokens, $fresh, $connection,
            EventId::tryParse($request->getHeaderLine('Last-Event-ID')) ?? EventId::tryParse($cursor),
        );
    }
}
