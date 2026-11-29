<?php

namespace Arttecs\Murmur\Server\Relay;

use Closure;
use React\Promise\PromiseInterface;

/**
 * Subscribe to the shared whisper channel using the relay's Redis lifecycle.
 *
 * @internal
 */
class RedisWhisperFanout extends RedisSubscriptionRelay implements WhisperFanout
{
    private Closure $deliver;

    /** Subscribe to the fan-out channel without using the relay request listener. */
    public function startFanout(string $node, Closure $deliver): void
    {
        $this->deliver = $deliver;
        $this->start($node);
    }

    /** Check local subscriber health and the capacity to start another publish. */
    public function canPublish(): bool
    {
        return $this->healthy() && $this->publishing < 1000;
    }

    /** Publish an already authenticated message. */
    public function broadcast(string $message, float $timeout): PromiseInterface
    {
        return $this->publishRaw($this->channel(''), $message, $timeout);
    }

    /** Redis fan-out publishes without waiting for admission. */
    public function awaitsAdmission(): bool
    {
        return false;
    }

    /** Route every node to the shared fan-out channel. */
    protected function channel(string $node): string
    {
        return $this->prefix.':whisper';
    }

    /** Hand incoming messages to the whisper validator. */
    protected function receive(string $message): void
    {
        if (! $this->closed) {
            ($this->deliver)($message);
        }
    }
}
