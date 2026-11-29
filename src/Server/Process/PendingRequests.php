<?php

namespace Arttecs\Murmur\Server\Process;

use React\EventLoop\LoopInterface;
use React\EventLoop\TimerInterface;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;
use Throwable;

use function React\Promise\resolve;

/**
 * Correlate pipe replies with local promises and deadlines.
 *
 * @internal
 */
class PendingRequests
{
    /** Maximum bytes retained while waiting for outbound pipe space. */
    protected const QUEUED_BYTES = 2_097_152;

    /** Bytes currently queued for the outbound pipe. */
    protected int $queuedBytes = 0;

    /** Active requests by their opaque identifier. */
    protected array $pending = [];

    /** Requests held at capacity until their deadline, which do not count toward it. */
    protected array $held = [];

    /** Relay requests waiting for space in the outbound pipe. */
    protected array $queued = [];

    /** Create a request tracker on the worker loop. */
    public function __construct(protected LoopInterface $loop, protected Channel $channel)
    {
        $channel->onDrain($this->flush(...));
    }

    /** Retry queued requests in order when space becomes available. */
    protected function flush(): void
    {
        foreach ($this->queued as $request => [$frame, $deadline]) {
            if ($deadline <= hrtime(true)) {
                $this->dequeue($request);

                continue;
            }
            if (! $this->channel->sendFrame($frame)) {
                return;
            }
            $this->dequeue($request);
        }
    }

    /**
     * Resolve the unsent fallback if admission fails, or the supplied lost fallback if
     * a sent request loses its channel or expires without a validated reply.
     */
    public function send(array $message, float $timeout, callable $accept, mixed $lost = null, ?int $maxPending = null, bool $waitForDrain = false, mixed $unsent = null): PromiseInterface
    {
        if (! $this->channel->writable() || ! is_finite($timeout) || $timeout <= 0) {
            return resolve($unsent);
        }

        $atCapacity = $maxPending !== null && count($this->pending) - count($this->held) >= $maxPending;
        if ($atCapacity && ! $waitForDrain) {
            return resolve($unsent);
        }

        try {
            $request = bin2hex(random_bytes(16));
        } catch (Throwable) {
            return resolve($unsent);
        }

        $deferred = new Deferred(fn () => $this->settle($request, $this->pending[$request][3] ?? null));
        $timer = $this->deadline($request, hrtime(true) / 1e9 + $timeout, $timeout);
        $this->pending[$request] = [$deferred, $timer, $accept, $atCapacity ? null : $lost];
        if ($atCapacity) {
            $this->held[$request] = true;

            return $deferred->promise();
        }

        try {
            $frame = Channel::encode($message + ['request' => $request]);
            $deadline = $message['deadline'] ?? PHP_INT_MAX;
            if ($waitForDrain) {
                if ($deadline > hrtime(true) && $this->channel->fits($frame)
                    && ($this->queued !== [] || ! $this->channel->sendFrame($frame))
                    && ($this->queued === [] || $this->queuedBytes + strlen($frame) <= self::QUEUED_BYTES)) {
                    $this->queued[$request] = [$frame, $deadline];
                    $this->queuedBytes += strlen($frame);
                }
            } elseif ($deadline <= hrtime(true) || ! $this->channel->sendFrame($frame)) {
                $this->settle($request, $unsent);
            }
        } catch (Throwable) {
            if (! $waitForDrain) {
                $this->settle($request, $unsent);
            }
        }

        return $deferred->promise();
    }

    /** Recheck the monotonic deadline when the event loop wakes early. */
    protected function deadline(string $request, float $deadline, float $after): TimerInterface
    {
        return $this->loop->addTimer($after, function (TimerInterface $timer) use ($request, $deadline): void {
            if (($this->pending[$request][1] ?? null) !== $timer) {
                return;
            }

            $remaining = $deadline - hrtime(true) / 1e9;
            if ($remaining > 0) {
                $this->pending[$request][1] = $this->deadline($request, $deadline, max(0.001, $remaining));

                return;
            }

            $this->settle($request, $this->pending[$request][3] ?? null);
        });
    }

    /** Resolve a matching request only when its response passes validation. */
    public function receive(array $message, mixed $value): void
    {
        $request = $message['request'] ?? null;
        if (WorkerProtocol::token($request) && isset($this->pending[$request]) && ($this->pending[$request][2])($message)) {
            $this->settle($request, $value);
        }
    }

    /** Cancel the deadline and release one request. */
    protected function settle(string $request, mixed $value): void
    {
        if (! isset($this->pending[$request])) {
            return;
        }

        [$deferred, $timer] = $this->pending[$request];
        unset($this->pending[$request], $this->held[$request]);
        $this->dequeue($request);
        $this->loop->cancelTimer($timer);
        $deferred->resolve($value);
    }

    /** Release the encoded frame after sending, cancellation, or expiry. */
    protected function dequeue(string $request): void
    {
        if (isset($this->queued[$request])) {
            $this->queuedBytes -= strlen($this->queued[$request][0]);
            unset($this->queued[$request]);
        }
    }

    /** Settle every tracked request using its configured fallback. */
    public function close(): void
    {
        foreach (array_keys($this->pending) as $request) {
            $this->settle($request, $this->pending[$request][3] ?? null);
        }
    }
}
