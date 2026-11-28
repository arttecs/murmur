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

        if (! is_int($status) || $status < 200 || $status > 599
            || ($body !== null && ! is_array($body))
            || ($retryAfter !== null && (! is_int($retryAfter) || $retryAfter < 1))) {
            return null;
        }

        return new self($status, $body, $retryAfter);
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
