<?php

namespace Arttecs\Murmur\Server\Process;

use Closure;
use Generator;
use SplQueue;

/**
 * Stream bootstrap frames ahead of bounded live traffic.
 *
 * The underlying pipe also holds a bounded buffer: this writer stops at
 * the first write that crosses the pipe's high-water mark.
 *
 * @internal
 */
class WorkerOutput
{
    /** Frames waiting behind the snapshot or pipe backpressure. */
    protected SplQueue $queue;

    /** Bytes still waiting in the application queue. */
    protected int $queuedBytes = 0;

    /** Whether the bootstrap delimiter is still pending. */
    protected bool $bootstrapping;

    /** Whether the pipe has reported backpressure. */
    protected bool $blocked = false;

    /** Whether output has failed. */
    protected bool $closed = false;

    /** Initialize the stream and resume pumping after each drain. */
    public function __construct(
        protected Channel $channel,
        protected ?Generator $snapshot,
        protected int $limit,
        protected Closure $overflow,
    ) {
        $this->queue = new SplQueue;
        $this->bootstrapping = $snapshot !== null;
        $channel->onDrain(function (): void {
            $this->blocked = false;
            $this->pump();
        });
        $this->pump();
    }

    /** Queue a live frame or disconnect a worker that cannot keep up. */
    public function send(string $frame): void
    {
        if ($this->closed || ! $this->channel->writable()) {
            return;
        }

        $bytes = strlen($frame);
        if ($this->queuedBytes + $bytes > $this->limit) {
            $this->closed = true;
            ($this->overflow)('pending channel output exceeded its limit');
            $this->channel->close();

            return;
        }

        $this->queuedBytes += $bytes;
        $this->queue->enqueue($frame);
        $this->pump();
    }

    /** Hand off frames until the pipe reports backpressure. */
    protected function pump(): void
    {
        while (! $this->blocked && ! $this->closed && $this->channel->writable()) {
            if ($this->snapshot?->valid()) {
                $frame = $this->snapshot->current();
                $this->snapshot->next();
            } elseif (! $this->queue->isEmpty()) {
                $this->snapshot = null;
                $frame = $this->queue->dequeue();
                $this->queuedBytes -= strlen($frame);
            } elseif ($this->bootstrapping) {
                $this->snapshot = null;
                $this->bootstrapping = false;
                $frame = Channel::encode(['type' => 'snapshot_end']);
            } else {
                $this->snapshot = null;

                return;
            }

            $this->blocked = ! $this->channel->write($frame);
        }
    }
}
