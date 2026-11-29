<?php

namespace Arttecs\Murmur\Server\Relay;

use Arttecs\Murmur\Server\Process\WorkerBus;
use Closure;
use React\Promise\PromiseInterface;

use function React\Promise\resolve;

/** @internal */
class ChannelWhisperFanout implements WhisperFanout
{
    /** Callback for local whisper delivery. */
    protected ?Closure $deliver = null;

    /** Receive supervisor deliveries through the worker bus. */
    public function __construct(protected WorkerBus $bus)
    {
        $bus->listenForWhispers($this->receive(...));
    }

    /** Route supervisor drop counts to the sending worker’s metrics. */
    public function recordDrops(Closure $record): void
    {
        $this->bus->listenForWhispers($this->receive(...), $record);
    }

    /** Register the local delivery callback. */
    public function startFanout(string $node, Closure $deliver): void
    {
        $this->deliver = $deliver;
    }

    /** Report whether the worker can submit a new whisper. */
    public function canPublish(): bool
    {
        return $this->deliver !== null && $this->bus->canWhisper();
    }

    /** Deliver locally after the supervisor admits the whisper. */
    public function broadcast(string $message, float $timeout): PromiseInterface
    {
        return $this->canPublish() ? $this->bus->whisper($message, $timeout)->then(function (int $accepted) use ($message): int {
            if ($accepted > 0) {
                $this->receive($message);
            }

            return $accepted;
        }) : resolve(0);
    }

    /** The supervisor acknowledges admission before HTTP acceptance. */
    public function awaitsAdmission(): bool
    {
        return true;
    }

    /** Release the local delivery callback. */
    public function close(): void
    {
        $this->deliver = null;
    }

    /** Deliver an admitted whisper to local subscribers. */
    protected function receive(string $message): void
    {
        if ($this->deliver !== null) {
            ($this->deliver)($message);
        }
    }
}
