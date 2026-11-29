<?php

namespace Arttecs\Murmur\Tests\Support;

use React\EventLoop\LoopInterface;
use React\EventLoop\Timer\Timer;
use React\EventLoop\TimerInterface;

/**
 * Advance presence timers explicitly while the wrapped loop serves I/O.
 *
 * @internal
 */
class ManualPresenceLoop extends EarlyTimerLoop
{
    public function __construct(LoopInterface $loop, private ?float $onlyDelay = null)
    {
        parent::__construct($loop);
    }

    public function addTimer($interval, $callback): TimerInterface
    {
        if ($this->onlyDelay !== null && $interval !== $this->onlyDelay) {
            return $this->loop->addTimer($interval, $callback);
        }

        $timer = new Timer($interval, $callback);
        $this->pending[spl_object_id($timer)] = $timer;

        return $timer;
    }

    public function cancelTimer(TimerInterface $timer): void
    {
        $key = spl_object_id($timer);
        if (isset($this->pending[$key])) {
            unset($this->pending[$key]);

            return;
        }

        $this->loop->cancelTimer($timer);
    }

    public function nextDelay(): ?float
    {
        return ($this->pending[array_key_first($this->pending)] ?? null)?->getInterval();
    }

    public function fire(?float $delay = null): void
    {
        $pending = $delay === null ? $this->pending : array_filter(
            $this->pending,
            fn (TimerInterface $timer): bool => $timer->getInterval() === $delay,
        );
        $key = array_key_first($pending);
        $timer = $this->pending[$key];
        unset($this->pending[$key]);
        ($timer->getCallback())($timer);
    }
}
