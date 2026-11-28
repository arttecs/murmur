<?php

namespace Arttecs\Murmur\Contracts;

use React\Promise\PromiseInterface;

/**
 * Deliver live subscription changes between server nodes.
 *
 * The server authenticates messages. Untrusted parties must still be unable to
 * write to the transport.
 */
interface SubscriptionRelay
{
    /**
     * Listen on the local node's address, a 16-character lowercase hexadecimal ID.
     * The synchronous handler returns the reply. A throwing handler drops the request.
     * Requests and replies are JSON-safe arrays.
     *
     * @param  callable(array<array-key, mixed>): array<array-key, mixed>  $handler
     */
    public function listen(string $node, callable $handler): void;

    /**
     * Deliver only to the addressed node and accept replies only from that node.
     * Never throw or reject. Resolve null promptly if no listener exists, or by
     * the deadline if no reply arrives. An early null signals unreachability and
     * a null at the deadline signals a timeout.
     *
     * @param  array<array-key, mixed>  $request
     * @return PromiseInterface<array<array-key, mixed>|null>
     */
    public function send(string $node, array $request, float $timeoutSeconds): PromiseInterface;

    /** Report without I/O whether the local node can receive requests. */
    public function healthy(): bool;

    /** Stop delivery, promptly settle pending sends with null and release resources. Idempotent. */
    public function close(): void;
}
