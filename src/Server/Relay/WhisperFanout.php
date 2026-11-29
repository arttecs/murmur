<?php

namespace Arttecs\Murmur\Server\Relay;

use Closure;
use React\Promise\PromiseInterface;

/** @internal */
interface WhisperFanout
{
    public function startFanout(string $node, Closure $deliver): void;

    public function canPublish(): bool;

    /** @return PromiseInterface<int> */
    public function broadcast(string $message, float $timeout): PromiseInterface;

    /** Whether HTTP acceptance waits for the transport's admission decision. */
    public function awaitsAdmission(): bool;

    public function close(): void;
}
