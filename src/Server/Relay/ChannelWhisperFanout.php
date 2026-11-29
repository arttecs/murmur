<?php

namespace Arttecs\Murmur\Server\Relay;

use Arttecs\Murmur\Server\Process\WorkerBus;
use Closure;
use React\Promise\PromiseInterface;

use function React\Promise\resolve;

/** @internal */
class ChannelWhisperFanout implements WhisperFanout
{
    protected ?Closure $deliver = null;

    public function __construct(protected WorkerBus $bus)
    {
        $bus->listenForWhispers($this->receive(...));
    }

    public function startFanout(string $node, Closure $deliver): void
    {
        $this->deliver = $deliver;
    }

    public function canPublish(): bool
    {
        return $this->deliver !== null && $this->bus->canWhisper();
    }

    public function broadcast(string $message, float $timeout): PromiseInterface
    {
        return $this->canPublish() ? $this->bus->whisper($message, $timeout)->then(function (int $accepted) use ($message): int {
            if ($accepted > 0) {
                $this->receive($message);
            }

            return $accepted;
        }) : resolve(0);
    }

    public function awaitsAdmission(): bool
    {
        return true;
    }

    public function close(): void
    {
        $this->deliver = null;
    }

    protected function receive(string $message): void
    {
        if ($this->deliver !== null) {
            ($this->deliver)($message);
        }
    }
}
