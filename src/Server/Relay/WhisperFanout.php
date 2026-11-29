<?php

namespace Arttecs\Murmur\Server\Relay;

use Closure;
use React\Promise\PromiseInterface;

/** @internal */
interface WhisperFanout
{
    /** Register the consumer for incoming deliveries. */
    public function startFanout(string $node, Closure $deliver): void;

    /** Report whether the transport can accept a whisper. */
    public function canPublish(): bool;

    /** Send an ephemeral message and resolve its transport acceptance count.
     *
     * @return PromiseInterface<int>
     */
    public function broadcast(string $message, float $timeout): PromiseInterface;

    /** Whether HTTP acceptance waits for the transport's admission decision. */
    public function awaitsAdmission(): bool;

    /** Stop receiving deliveries and release transport resources. */
    public function close(): void;
}
