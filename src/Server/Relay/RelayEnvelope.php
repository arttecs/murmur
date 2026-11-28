<?php

namespace Arttecs\Murmur\Server\Relay;

use InvalidArgumentException;
use JsonException;
use SensitiveParameter;

/**
 * Authenticate messages independently of the relay transport.
 *
 * @internal
 */
class RelayEnvelope
{
    /** Derived key used only for relay messages. */
    protected string $key;

    /** @param  string  $secret  Shared server secret. */
    public function __construct(#[SensitiveParameter] string $secret)
    {
        $this->key = hash_hmac('sha256', 'murmur-relay-v1', $secret, true);
    }

    /** Sign a request with a fresh correlation nonce. */
    public function request(string $from, string $to, array $payload): array
    {
        $nonce = bin2hex(random_bytes(16));

        return $payload + ['from' => $from, 'to' => $to, 'nonce' => $nonce, 'mac' => $this->mac('request', $from, $to, $nonce, $payload)];
    }

    /** Verify the request and return its authenticated payload. */
    public function verifyRequest(string $node, array $request): array
    {
        $from = $request['from'] ?? null;
        $to = $request['to'] ?? null;
        $nonce = $request['nonce'] ?? null;
        $mac = $request['mac'] ?? null;
        $payload = array_diff_key($request, array_flip(['from', 'to', 'nonce', 'mac']));

        if ($to !== $node || ! is_string($from) || preg_match('/\A[0-9a-f]{16}\z/', $from) !== 1
            || ! is_string($nonce) || preg_match('/\A[0-9a-f]{32}\z/', $nonce) !== 1
            || ! is_string($mac) || ! hash_equals($this->mac('request', $from, $to, $nonce, $payload), $mac)) {
            throw new InvalidArgumentException('Invalid subscription relay request authentication.');
        }

        return $payload;
    }

    /** Bind a signed reply to its request. */
    public function reply(array $request, array $result): array
    {
        return $result + ['mac' => $this->mac('reply', $request['from'], $request['to'], $request['nonce'], $result)];
    }

    /** Return the result only if its authentication matches the request. */
    public function verifyReply(array $request, array $reply): ?array
    {
        $mac = $reply['mac'] ?? null;
        unset($reply['mac']);

        try {
            return is_string($mac) && hash_equals($this->mac('reply', $request['from'], $request['to'], $request['nonce'], $reply), $mac)
                ? $reply : null;
        } catch (JsonException) {
            return null;
        }
    }

    /** Sign a canonical JSON tuple with an explicit message type. */
    protected function mac(string $type, string $from, string $to, string $nonce, array $payload): string
    {
        return hash_hmac('sha256', json_encode([$type, $from, $to, $nonce, $this->canonical($payload)], JSON_THROW_ON_ERROR | JSON_PRESERVE_ZERO_FRACTION), $this->key);
    }

    /** Sort object keys recursively while retaining list order. */
    protected function canonical(array $value): array
    {
        if (! array_is_list($value)) {
            ksort($value, SORT_STRING);
        }

        return array_map(fn (mixed $item): mixed => is_array($item) ? $this->canonical($item) : $item, $value);
    }
}
