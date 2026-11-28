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
    /** Active requests by their opaque identifier. */
    protected array $pending = [];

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
                unset($this->queued[$request]);

                continue;
            }
            if (! $this->channel->sendFrame($frame)) {
                return;
            }
            unset($this->queued[$request]);
        }
    }

    /**
     * Resolve null if the request cannot be sent, or the supplied fallback if
     * a sent request loses its channel or expires without a validated reply.
     */
    public function send(array $message, float $timeout, callable $accept, mixed $lost = null, ?int $maxPending = null, bool $waitForDrain = false): PromiseInterface
    {
        if (! $this->channel->writable() || ! is_finite($timeout) || $timeout <= 0) {
            return resolve(null);
        }

        if ($maxPending !== null && count($this->pending) >= $maxPending) {
            if (! $waitForDrain) {
                return resolve(null);
            }

            $deferred = new Deferred;
            $this->loop->addTimer($timeout, fn () => $deferred->resolve(null));

            return $deferred->promise();
        }

        try {
            $request = bin2hex(random_bytes(16));
        } catch (Throwable) {
            return resolve(null);
        }

        $deferred = new Deferred(fn () => $this->settle($request, $lost));
        $timer = $this->deadline($request, hrtime(true) / 1e9 + $timeout, $timeout);
        $this->pending[$request] = [$deferred, $timer, $accept, $lost];

        try {
            $message += ['request' => $request];
            if ($waitForDrain) {
                $frame = Channel::encode($message);
                if ($this->channel->fits($frame) && ($this->queued !== [] || ! $this->channel->sendFrame($frame))) {
                    $this->queued[$request] = [$frame, $message['deadline']];
                }
            } elseif (! $this->channel->send($message)) {
                $this->settle($request, null);
            }
        } catch (Throwable) {
            if (! $waitForDrain) {
                $this->settle($request, null);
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
        unset($this->pending[$request], $this->queued[$request]);
        $this->loop->cancelTimer($timer);
        $deferred->resolve($value);
    }

    /** Settle every sent request using its configured fallback. */
    public function close(): void
    {
        foreach (array_keys($this->pending) as $request) {
            $this->settle($request, $this->pending[$request][3] ?? null);
        }
    }
}
