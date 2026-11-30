<?php

namespace Arttecs\Murmur\Server;

use Arttecs\Murmur\Server\Http\DirectSseWriter;
use Arttecs\Murmur\Server\Sse\Frame;
use Closure;
use React\Stream\WritableStreamInterface;

/**
 * Manage an open server-sent event stream.
 *
 * @internal
 */
class Connection
{
    /**
     * The number of bytes written under backpressure since the last drain.
     */
    protected int $bufferedBytes = 0;

    /**
     * Indicates whether the connection has closed.
     */
    protected bool $closed = false;

    /**
     * The first known reason for ending the connection.
     */
    protected ?string $closeReason = null;

    /**
     * The listeners to notify when the connection closes.
     *
     * @var list<callable(string): void|ConnectionCloseListener>
     */
    protected array $closeListeners = [];

    /**
     * The connection identifier used for sender exclusion.
     */
    public readonly string $id;

    /**
     * Create a connection and listen for stream events.
     */
    public function __construct(
        protected WritableStreamInterface $stream,
        protected int $maxBufferBytes = 1048576,
        protected ?Metrics $metrics = null,
        ?string $id = null,
    ) {
        $this->id = $id ?? bin2hex(random_bytes(16));

        $this->metrics?->increment('murmur_connections_opened_total');

        $this->stream->on('drain', $this->handleDrain(...));

        if (! $this->stream instanceof DirectSseWriter) {
            $this->stream->on('error', fn () => $this->close('error'));
        }
        $this->stream->on('close', [$this, 'close']);
    }

    /** Reset legacy stream accounting when its buffer drains. */
    protected function handleDrain(): void
    {
        $this->bufferedBytes = 0;
    }

    /**
     * Write a frame and close the connection if it exceeds the backpressure limit.
     */
    public function send(string $frame): void
    {
        if ($this->writeFrame($frame) && $frame === Frame::gap()) {
            $this->metrics?->increment('murmur_gaps_total');
        }
    }

    /**
     * Send a heartbeat at the hub's dispatched position.
     */
    public function sendHeartbeat(EventId $position, string $frame, string $fallback): void
    {
        $this->send($frame);
    }

    /**
     * Hand a frame to a writable stream and track bytes and backpressure.
     */
    protected function writeFrame(string $frame): bool
    {
        if ($this->closed || ! $this->stream->isWritable()) {
            return false;
        }

        $writable = $this->stream->write($frame);
        $bytes = strlen($frame);
        $this->metrics?->increment('murmur_bytes_sent_total', $bytes);

        if (! $writable) {
            if (! $this->stream instanceof DirectSseWriter) {
                $this->bufferedBytes += $bytes;
            }

            if ($this->pendingBytes() > $this->maxBufferBytes) {
                $this->metrics?->increment('murmur_slow_consumers_total');
                $this->close('slow_consumer');
            }
        }

        return true;
    }

    /** Count bytes under backpressure according to the stream's transport. */
    protected function pendingBytes(): int
    {
        return $this->stream instanceof DirectSseWriter ? $this->stream->bufferedBytes() : $this->bufferedBytes;
    }

    /** Drop ephemeral frames under backpressure without affecting durable events. */
    public function sendWhisper(string $frame): void
    {
        $pending = $this->pendingBytes();
        if ($pending > $this->maxBufferBytes / 2 || $pending + strlen($frame) > $this->maxBufferBytes) {
            $this->metrics?->increment('murmur_whispers_dropped_total', labels: ['reason' => 'slow']);

            return;
        }

        if ($this->writeFrame($frame)) {
            $this->metrics?->increment('murmur_whispers_delivered_total');
        }
    }

    /**
     * Encode and write an event to the stream.
     *
     * @throws \JsonException
     */
    public function sendEvent(Event $event, ?string $frame = null, ?Closure $marked = null): void
    {
        $frame = $this->eventFrame($event, $frame, $marked);

        if ($frame !== null) {
            $this->writeEventFrame($frame);
        }
    }

    /**
     * Resolve the frame for this connection, or skip a plain exclusion.
     *
     * @param  (Closure(): string)|null  $marked
     */
    protected function eventFrame(Event $event, ?string $frame = null, ?Closure $marked = null): ?string
    {
        if ($event->excludes($this->id)) {
            return null;
        }

        if ($event->exceptTab !== null && $event->exceptConnection === $this->id) {
            return $marked === null ? Frame::event($event, $event->exceptTab) : $marked();
        }

        return $frame ?? Frame::event($event);
    }

    /**
     * Write an event frame and record whether it came from replay.
     */
    protected function writeEventFrame(string $frame, bool $replayed = false): void
    {
        if ($this->writeFrame($frame)) {
            $this->metrics?->increment('murmur_events_sent_total');

            if ($replayed) {
                $this->metrics?->increment('murmur_replayed_events_total');
            }
        }
    }

    /**
     * End the stream, optionally writing a final frame before flushing.
     */
    public function end(?string $frame = null, string $reason = 'shutdown'): void
    {
        $this->closeReason ??= $reason;

        if ($this->stream instanceof DirectSseWriter) {
            $this->stream->deferFinalWrite();
        }

        if ($frame !== null) {
            $this->writeFrame($frame);
        }

        $this->stream->end();
    }

    /**
     * Close the stream and notify the connection's listeners.
     */
    public function close(string $reason = 'client'): void
    {
        if ($this->closed) {
            return;
        }

        $this->closed = true;
        $this->closeReason ??= $reason;
        $this->metrics?->increment('murmur_connections_closed_total');

        if ($this->stream instanceof DirectSseWriter) {
            try {
                $this->notifyCloseListeners();
            } finally {
                $this->stream->close();
            }

            return;
        }

        try {
            $this->stream->close();
        } finally {
            $this->notifyCloseListeners();
        }
    }

    /** Notify the current close listeners once, in registration order. */
    private function notifyCloseListeners(): void
    {
        $listeners = $this->closeListeners;
        $this->closeListeners = [];

        foreach ($listeners as $listener) {
            $this->notifyClose($listener);
        }
    }

    /**
     * Register a listener for the connection's close event, or call it now if already closed.
     *
     * @param  (callable(string): void)|ConnectionCloseListener  $listener
     */
    public function onClose(callable $listener): void
    {
        if ($this->closed) {
            $this->notifyClose($listener);

            return;
        }

        $this->closeListeners[] = $listener;
    }

    /** Supply the connection to shared close listeners. */
    private function notifyClose(callable $listener): void
    {
        if ($listener instanceof ConnectionCloseListener) {
            $listener($this->closeReason, $this);

            return;
        }

        $listener($this->closeReason);
    }

    /**
     * Determine if the connection is closed.
     */
    public function isClosed(): bool
    {
        return $this->closed;
    }
}
