<?php

namespace Arttecs\Murmur\Server\Process;

use Closure;
use SplQueue;

/**
 * Feed a worker from its cursor using the pipe's drain notification.
 *
 * @internal
 */
class WorkerOutput
{
    /** Maximum queued relay messages, including reserved space for results. */
    protected const RELAY_LIMIT = 128;

    /** Maximum queued relay bytes, with room for one larger legal frame. */
    protected const RELAY_BYTES = 2_097_152;

    /** The byte length of the relay queue. */
    protected int $relayBytes = 0;

    /** Maximum queued position markers per worker. */
    protected const MARKER_LIMIT = 1024;

    /** Relay messages served before the event log. */
    protected SplQueue $relays;

    /** Ordered acknowledgements and barriers. */
    protected SplQueue $markers;

    /** Next batch to send. */
    protected ?int $cursor = null;

    /** Whether to send the initial catch-up marker. */
    protected bool $bootstrapping = true;

    /** Whether a reset must be followed by a batch before a barrier can complete. */
    protected bool $needsBatch = false;

    /** Time at which the writer last crossed its high-water mark. */
    protected ?int $blockedAt = null;

    /** Start streaming and continue whenever the pipe drains. */
    public function __construct(
        protected Channel $channel,
        protected BatchLog $log,
        protected Closure $kill,
    ) {
        $this->relays = new SplQueue;
        $this->markers = new SplQueue;
        $channel->onDrain(function (): void {
            $this->blockedAt = null;
            $this->pump();
        });
        $this->pump();
    }

    /** Enqueue a relay message if it fits in the bounded control queue. */
    public function relay(array $message, bool $failure = false): bool
    {
        $frame = Channel::encode($message);
        $length = strlen($frame);
        if ((! $failure && $this->relayBytes + $length > max(self::RELAY_BYTES, $length))
            || $this->relays->count() >= ($failure ? self::RELAY_LIMIT : intdiv(self::RELAY_LIMIT, 2))
            || ! $this->channel->writable() || ! $this->channel->fits($frame)) {
            return false;
        }

        $this->relays->enqueue($frame);
        $this->relayBytes += $length;
        $this->pump();

        return true;
    }

    /** Enqueue a marker to follow all batches up to the given position. */
    public function mark(int $position, array $message, bool $publish = false): void
    {
        if ($this->markers->count() < self::MARKER_LIMIT) {
            $this->markers->enqueue([$position, Channel::encode($message), $publish]);
            $this->pump();
        }
    }

    /** Replace a worker whose writer has stopped draining. */
    public function checkProgress(int $now, float $timeout): void
    {
        if ($this->blockedAt !== null && $now - $this->blockedAt >= $timeout * 1e9) {
            ($this->kill)('worker channel stopped making progress');
            $this->channel->close();
        }
    }

    /** Send until the writer crosses its high-water mark. */
    public function pump(): void
    {
        while ($this->blockedAt === null && $this->channel->writable() && ($frame = $this->nextFrame()) !== null) {
            if (! $this->channel->write($frame)) {
                $this->blockedAt = hrtime(true);
            }
        }
    }

    /** Pick the next control message, reset, or batch for this worker. */
    protected function nextFrame(): ?string
    {
        if (! $this->relays->isEmpty()) {
            $frame = $this->relays->dequeue();
            $this->relayBytes -= strlen($frame);

            return $frame;
        }

        if (! $this->needsBatch && $this->cursor !== null && ! $this->markers->isEmpty() && $this->markers->bottom()[0] <= $this->cursor) {
            return $this->markers->dequeue()[1];
        }

        [$oldest, $floor] = $this->log->start();
        if ($this->cursor === null || $this->cursor < $oldest) {
            $skipped = new SplQueue;
            foreach ($this->markers as [$position, $frame, $publish]) {
                if (! $publish || $position > $oldest) {
                    $skipped->enqueue([$position, $frame, $publish]);
                }
            }
            $this->markers = $skipped;
            $this->needsBatch = $this->cursor !== null;
            $this->cursor = $oldest;

            return Channel::encode(['type' => 'reset', 'floor' => $floor]);
        }

        $frame = $this->log->frame($this->cursor);
        if ($frame !== null) {
            $this->cursor++;
            $this->needsBatch = false;

            return $frame;
        }

        if ($this->bootstrapping) {
            $this->bootstrapping = false;

            return Channel::encode(['type' => 'caught_up']);
        }

        return null;
    }
}
