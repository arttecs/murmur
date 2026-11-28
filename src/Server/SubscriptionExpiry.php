<?php

namespace Arttecs\Murmur\Server;

use Closure;
use React\EventLoop\LoopInterface;
use React\EventLoop\TimerInterface;

/**
 * Maintain the wall-clock deadline of a stream's private grants.
 *
 * @internal
 */
class SubscriptionExpiry
{
    /** The currently scheduled expiry. */
    protected ?TimerInterface $timer = null;

    /**
     * Schedule expiry on the stream's event loop.
     *
     * @param  LoopInterface  $loop  The stream's event loop.
     * @param  Closure(): void  $expire  Callback that ends the stream.
     */
    public function __construct(
        protected LoopInterface $loop,
        protected Closure $expire,
    ) {}

    /**
     * Replace the deadline, or cancel it for a public-only or closed stream.
     */
    public function schedule(?int $expiresAt): void
    {
        if ($this->timer !== null) {
            $this->loop->cancelTimer($this->timer);
            $this->timer = null;
        }

        $now = microtime(true);
        $expiresAt = static::deadline($expiresAt, $now);
        if ($expiresAt === null) {
            return;
        }

        $delay = $expiresAt - $now;
        $this->timer = $this->loop->addTimer(max(0.0, $delay), function (TimerInterface $fired) use ($expiresAt): void {
            if ($this->timer !== $fired) {
                return;
            }

            $remaining = $expiresAt - microtime(true);
            if ($remaining > 0.0) {
                $this->timer = $this->loop->addTimer(max(0.001, $remaining), $fired->getCallback());

                return;
            }

            $this->timer = null;
            ($this->expire)();
        });
    }

    /**
     * Normalize deadlines that are beyond the supported timer horizon.
     */
    public static function deadline(?int $expiresAt, float $now): ?int
    {
        if ($expiresAt === null) {
            return null;
        }

        $delay = $expiresAt - $now;

        return $delay > 315_360_000 || $delay >= intdiv(PHP_INT_MAX, 1000) ? null : $expiresAt;
    }
}
