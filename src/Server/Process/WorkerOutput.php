<?php

namespace Arttecs\Murmur\Server\Process;

use Closure;
use JsonException;
use SplQueue;

/**
 * Feed a worker from its cursor using the pipe's drain notification.
 *
 * @internal
 */
class WorkerOutput
{
    /** Maximum queued relay messages, including reserved space for results. */
    protected const RELAY_LIMIT = 4096;

    /** Maximum queued relay bytes, with room for one larger legal frame. */
    protected const RELAY_BYTES = 2_097_152;

    /** The byte length of the relay queue. */
    protected int $relayBytes = 0;

    /** Maximum queued publish acknowledgements per worker. */
    protected const MARKER_LIMIT = 1024;

    /** Maximum gated presence replies. */
    protected const PRESENCE_COUNT = 256;

    /** Maximum-size snapshots reserved in the reply budget. */
    protected const PRESENCE_SNAPSHOTS = 3;

    /** Maximum queued whisper deliveries. */
    protected const WHISPER_COUNT = 32;

    /** Maximum queued delivery bytes, allowing one larger frame. */
    protected const WHISPER_BYTES = 262_144;

    /** Compact admission results. */
    protected SplQueue $whisperResults;

    /** Compact presence refusals. */
    protected SplQueue $presenceRefusals;

    /** Pending whisper deliveries. */
    protected SplQueue $whispers;

    /** Encoded bytes waiting in the whisper delivery queue. */
    protected int $whisperBytes = 0;

    /** Whether an ephemeral write triggered backpressure. */
    protected bool $blockedByWhisper = false;

    /** Encoded bytes held behind the presence position gate. */
    protected int $presenceBytes = 0;

    /** Number of presence results within the ordered marker queue. */
    protected int $presenceCount = 0;

    /** Relay calls and results awaiting a write. */
    protected SplQueue $relays;

    /** Whether a relay frame was last selected. */
    protected bool $servedRelay = false;

    /** The newest barrier, which supersedes any older expired barrier. */
    protected ?array $barrier = null;

    /** Publish acknowledgements ordered by log position. */
    protected SplQueue $publishes;

    /** Maximum queued compact publish refusals, including timed-out requests. */
    protected const PUBLISH_REFUSALS = 2048;

    /** Compact rejections for publishes that were never appended. */
    protected SplQueue $rejections;

    /** Whether the worker has completed bootstrap and bound its listener. */
    protected bool $ready = false;

    /** Next batch to send. */
    protected ?int $cursor = null;

    /** Whether to send the initial catch-up marker. */
    protected bool $bootstrapping = true;

    /** Whether a reset must be followed by a batch before a barrier can complete. */
    protected bool $needsBatch = false;

    /** Time at which the writer last crossed its high-water mark. */
    protected ?int $blockedAt = null;

    /** First time the current stall was observed after readiness. */
    protected ?int $stallStartedAt = null;

    /** Start streaming and continue whenever the pipe drains. */
    public function __construct(
        protected Channel $channel,
        protected BatchLog $log,
        protected Closure $kill,
        protected int $maxPresenceFrame = 0,
    ) {
        $this->whispers = new SplQueue;
        $this->whisperResults = new SplQueue;
        $this->presenceRefusals = new SplQueue;
        $this->relays = new SplQueue;
        $this->publishes = new SplQueue;
        $this->rejections = new SplQueue;
        $channel->onDrain(function (): void {
            $this->blockedAt = $this->stallStartedAt = null;
            $this->blockedByWhisper = false;
            $this->pump();
        });
        $this->pump();
    }

    /** Enqueue a relay message if it fits in the bounded control queue. */
    public function relay(array $message, bool $failure = false): bool
    {
        try {
            $frame = Channel::encode($message);
        } catch (JsonException) {
            return false;
        }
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
        $marker = [$position, Channel::encode($message)];
        if ($publish) {
            $this->publishes->enqueue($marker);
        } else {
            $this->barrier = $marker;
        }
        $this->pump();
    }

    /** Reserve room for one maximum-sized presence response. */
    public function canReplyPresence(): bool
    {
        return $this->presenceCount < self::PRESENCE_COUNT
            && $this->presenceBytes <= (self::PRESENCE_SNAPSHOTS - 1) * $this->maxPresenceFrame;
    }

    /** Queue a presence result behind the same cursor gate as publish replies. */
    public function markPresence(int $position, array $message): void
    {
        $frame = Channel::encode($message);
        if ($this->channel->fits($frame)) {
            $this->presenceBytes += strlen($frame);
            $this->presenceCount++;
            $this->publishes->enqueue([$position, $frame, $message['request']]);
            $this->pump();
        }
    }

    /** Check whether another publish acknowledgement can be tracked. */
    public function canPublish(): bool
    {
        return $this->publishes->count() - $this->presenceCount < self::MARKER_LIMIT;
    }

    /**
     * Send a compact response for a publish that was never appended.
     *
     * A full queue drops its oldest refusal, whose request then ends at its own deadline.
     */
    public function reject(string $request): void
    {
        if ($this->rejections->count() >= self::PUBLISH_REFUSALS) {
            $this->rejections->dequeue();
        }
        $this->rejections->enqueue(Channel::encode(['type' => 'rejected', 'request' => $request]));
        $this->pump();
    }

    /** Refuse an operation before changing membership. */
    public function rejectPresence(string $request): void
    {
        $this->queuePresenceRefusal($request, 'unavailable');
        $this->pump();
    }

    /** Keep the newest compact replies when the worker stops draining. */
    protected function queuePresenceRefusal(string $request, string $status): void
    {
        if ($this->presenceRefusals->count() >= WorkerBus::PRESENCE_PENDING) {
            $this->presenceRefusals->dequeue();
        }
        $this->presenceRefusals->enqueue(Channel::encode(['type' => 'presence_result', 'request' => $request, 'status' => $status]));
    }

    /** Start monitoring pipe progress once the server is ready. */
    public function ready(): void
    {
        $this->ready = true;
        $this->stallStartedAt = null;
        $this->rearmProgress(hrtime(true));
    }

    /**
     * Allow a blocked pipe time to drain after monitoring was interrupted.
     *
     * The unmonitored nanoseconds do not count toward the total stall bound.
     */
    public function rearmProgress(int $now, int $unmonitored = 0): void
    {
        if ($this->blockedAt !== null) {
            $this->stallStartedAt = min($now, ($this->stallStartedAt ?? $now) + max(0, $unmonitored));
            $this->blockedAt = $now;
        }
    }

    /** Keep ephemeral acknowledgements out of the reliable control queues. */
    public function whisperResult(string $request, bool $accepted, int $drops = 0): bool
    {
        if ($this->whisperResults->count() >= WorkerBus::WHISPER_PENDING || ! $this->channel->writable()) {
            return false;
        }
        $this->whisperResults->enqueue(Channel::encode(['type' => 'whisper_result', 'request' => $request, 'accepted' => $accepted, 'drops' => $drops]));
        $this->pump();

        return true;
    }

    /** Whether the worker has completed bootstrap. */
    public function isReady(): bool
    {
        return $this->ready;
    }

    /** Report how many appended events a ready worker tolerates without a reset. */
    public function room(): ?int
    {
        return $this->ready && $this->cursor !== null ? $this->log->room($this->cursor) : null;
    }

    /** Check the destination delivery budget. */
    public function canWhisper(string $frame): bool
    {
        $bytes = strlen($frame);

        return $this->ready && $this->channel->writable() && $this->channel->fits($frame)
            && $this->whispers->count() < self::WHISPER_COUNT
            && $this->whisperBytes + $bytes <= max(self::WHISPER_BYTES, $bytes);
    }

    /** Queue a delivery after checking its destination budget. */
    public function queueWhisper(string $frame): void
    {
        $this->whispers->enqueue($frame);
        $this->whisperBytes += strlen($frame);
    }

    /** Replace a worker whose writer has stopped draining. */
    public function checkProgress(int $now, float $timeout): void
    {
        if ($this->blockedByWhisper && $this->blockedAt !== null) {
            if ($this->cursor === $this->log->head() && $this->relays->isEmpty() && $this->publishes->isEmpty()
                && $this->rejections->isEmpty() && $this->presenceRefusals->isEmpty() && $this->barrier === null) {
                return;
            }
            $this->blockedByWhisper = false;
            $this->blockedAt = $this->stallStartedAt = $now;
        }
        if ($this->ready && $this->blockedAt !== null && ($now - $this->blockedAt >= $timeout * 1e9
            || $now - $this->stallStartedAt >= $timeout * 2e9)) {
            ($this->kill)('worker channel stopped making progress');
            $this->channel->close();
        }
    }

    /** Send until the writer crosses its high-water mark. */
    public function pump(): void
    {
        while ($this->blockedAt === null && $this->channel->writable()) {
            $frame = $this->whisperResults->isEmpty() ? null : $this->whisperResults->dequeue();
            $whisper = $frame !== null;
            if ($frame === null && ($frame = $this->nextFrame()) === null) {
                if ($this->whispers->isEmpty()) {
                    return;
                }
                $frame = $this->whispers->dequeue();
                $this->whisperBytes -= strlen($frame);
                $whisper = true;
            }
            if (! $this->channel->write($frame)) {
                $this->blockedAt = $this->stallStartedAt = hrtime(true);
                $this->blockedByWhisper = $whisper;
            }
        }
    }

    /** Pick the next control message, reset, or batch for this worker. */
    protected function nextFrame(): ?string
    {
        if ($this->servedRelay && ($frame = $this->nextLogFrame()) !== null) {
            $this->servedRelay = false;

            return $frame;
        }

        if (! $this->relays->isEmpty()) {
            $this->servedRelay = true;
            $frame = $this->relays->dequeue();
            $this->relayBytes -= strlen($frame);

            return $frame;
        }

        $this->servedRelay = false;

        return $this->nextLogFrame();
    }

    /** Pick a publish response, synchronization marker, or event batch. */
    protected function nextLogFrame(): ?string
    {
        if (! $this->rejections->isEmpty()) {
            return $this->rejections->dequeue();
        }

        if (! $this->presenceRefusals->isEmpty()) {
            return $this->presenceRefusals->dequeue();
        }

        [$oldest, $floor] = $this->log->start();
        if ($this->cursor === null || $this->cursor < $oldest) {
            $this->needsBatch = $this->cursor !== null;
            if ($this->needsBatch) {
                $count = $this->publishes->count();
                for ($index = 0; $index < $count; $index++) {
                    $marker = $this->publishes->dequeue();
                    if (isset($marker[2])) {
                        $this->presenceCount--;
                        $this->presenceBytes -= strlen($marker[1]);
                        $this->queuePresenceRefusal($marker[2], 'retry');
                    } else {
                        $this->publishes->enqueue($marker);
                    }
                }
            }
            $this->cursor = $oldest;

            return Channel::encode(['type' => 'reset', 'floor' => $floor]);
        }

        if (! $this->publishes->isEmpty() && $this->publishes->bottom()[0] <= $this->cursor) {
            $marker = $this->publishes->dequeue();
            if (isset($marker[2])) {
                $this->presenceCount--;
                $this->presenceBytes -= strlen($marker[1]);
            }

            return $marker[1];
        }

        if (! $this->needsBatch && $this->barrier !== null && $this->barrier[0] <= $this->cursor) {
            [, $frame] = $this->barrier;
            $this->barrier = null;

            return $frame;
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
