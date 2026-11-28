<?php

namespace Arttecs\Murmur\Contracts;

use React\Promise\PromiseInterface;

/** Deliver live subscription changes between server nodes. */
interface SubscriptionRelay
{
    /**
     * Listen on the local node's address. A throwing handler drops the request.
     *
     * @param  callable(array<string, mixed>): array<string, mixed>  $handler
     */
    public function listen(string $node, callable $handler): void;

    /**
     * Send a request, resolving null on failure or timeout. Never throw or reject.
     *
     * @param  array<string, mixed>  $request
     * @return PromiseInterface<array<string, mixed>|null>
     */
    public function send(string $node, array $request, float $timeoutSeconds): PromiseInterface;

    /** Report transport health without I/O. */
    public function healthy(): bool;

    /** Stop delivery, settle pending sends and release transport resources. */
    public function close(): void;
}
