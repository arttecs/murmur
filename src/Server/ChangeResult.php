<?php

namespace Arttecs\Murmur\Server;

use Psr\Http\Message\ResponseInterface;
use React\Http\Message\Response;

/**
 * Describe the result of a live subscription change.
 *
 * @internal
 */
readonly class ChangeResult
{
    /**
     * Store the HTTP status, optional JSON body and retry delay.
     *
     * @param  int  $status  HTTP status.
     * @param  ?array  $body  JSON response fields.
     * @param  ?int  $retryAfter  Delay in seconds before retrying.
     */
    public function __construct(
        public int $status,
        public ?array $body = null,
        public ?int $retryAfter = null,
    ) {}

    /**
     * Serialize the result for transport.
     */
    public function toArray(): array
    {
        return ['status' => $this->status, 'body' => $this->body, 'retryAfter' => $this->retryAfter];
    }

    /**
     * Read a serialized result.
     */
    public static function fromArray(array $data): ?self
    {
        $status = $data['status'] ?? null;
        $body = $data['body'] ?? null;
        $retryAfter = $data['retryAfter'] ?? null;

        if (($body !== null && ! is_array($body)) || ($retryAfter !== null && ! is_int($retryAfter))) {
            return null;
        }

        $fields = match ($status) {
            200 => ['rev', 'topics', 'denied', 'expires_at', 'position'],
            403, 404, 422 => ['error'],
            409 => ($body['error'] ?? null) === 'stale_revision' ? ['error', 'rev', 'topics'] : ['error'],
            202, 400, 413, 429, 503 => [],
            default => null,
        };

        if ($fields === null || ($fields === [] ? $body !== null : ! is_array($body))) {
            return null;
        }

        $body = $body === null ? null : array_intersect_key($body, array_flip($fields));
        if ($body !== null && count($body) !== count($fields)) {
            return null;
        }

        $valid = match ($status) {
            200 => is_int($body['rev']) && static::validTopics($body['topics']) && static::validTopics($body['denied'])
                && ($body['expires_at'] === null || is_int($body['expires_at']))
                && ($body['position'] === null || (is_string($body['position']) && EventId::tryParse($body['position']) !== null)),
            403 => $body['error'] === 'forbidden_topic',
            404 => $body['error'] === 'connection_not_found',
            409 => $body['error'] === 'not_attached'
                || ($body['error'] === 'stale_revision' && is_int($body['rev']) && static::validTopics($body['topics'])),
            422 => $body['error'] === 'invalid_token',
            429 => $retryAfter !== null,
            202, 400, 413, 503 => true,
        };

        return $valid ? new self($status, $body, $retryAfter === null ? null : max(1, min(60, $retryAfter))) : null;
    }

    /** Check that every entry in the list is a valid topic name. */
    protected static function validTopics(mixed $topics): bool
    {
        return is_array($topics) && array_is_list($topics)
            && array_filter($topics, fn (mixed $topic): bool => is_string($topic) && Topic::isValid($topic)) === $topics;
    }

    /**
     * Render the result with the request's CORS headers.
     */
    public function response(array $headers): ResponseInterface
    {
        if ($this->retryAfter !== null) {
            $headers['Retry-After'] = (string) $this->retryAfter;
        }

        if ($this->body === null) {
            return new Response($this->status, $headers);
        }

        return new Response($this->status, $headers + ['Content-Type' => 'application/json'], json_encode($this->body, JSON_THROW_ON_ERROR));
    }
}
