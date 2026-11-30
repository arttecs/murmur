<?php

namespace Arttecs\Murmur\Server\Http;

use Arttecs\Murmur\Server\Connection;
use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\Metrics;
use Arttecs\Murmur\Server\Presence\PresenceFrames;
use Arttecs\Murmur\Server\Replay;
use Arttecs\Murmur\Server\Sse\Frame;
use Closure;
use React\EventLoop\Loop;
use React\EventLoop\LoopInterface;
use React\EventLoop\TimerInterface;
use React\Stream\WritableStreamInterface;

/**
 * Hold frames from the hub until replay has caught up.
 *
 * @internal
 */
class HeldConnection extends Connection
{
    /** Seconds a queued snapshot can wait without writing a chunk. */
    private const PRESENCE_STALL_SECONDS = 60;

    public readonly string $handle;

    /** @var array<string, array{callable(): bool, int}> */
    private array $presenceQueue = [];

    private int $presenceBytes = 0;

    private ?TimerInterface $presenceDeadline = null;

    private LoopInterface $loop;

    /** @var array<string, int> */
    private array $presenceCounts = [];

    private bool $announcedAttachment = false;

    private bool $flushingPresence = false;

    /** @var list<callable(): void> */
    private array $attachListeners = [];

    /** Start counting presence transitions actually written for this topic. */
    public function samplePresence(string $topic): void
    {
        $this->presenceCounts[$topic] = 0;
    }

    /** Read the conservative number of transitions since the current join. */
    public function presenceCount(string $topic): int
    {
        return $this->presenceCounts[$topic] ?? 0;
    }

    /** Stop counting transitions after the join or subscription ends. */
    public function forgetPresence(string $topic): void
    {
        unset($this->presenceCounts[$topic]);
    }

    /** Remove a queued snapshot or failure for a dropped topic. */
    public function discardPresence(string $topic): void
    {
        $this->removePresence($topic);
        unset($this->presenceCounts[$topic]);
    }

    /** Get the largest presence frame this connection can send. */
    public function presenceChunkBytes(): int
    {
        return PresenceFrames::chunkBytes($this->maxBufferBytes);
    }

    /** Queue a frame producer to resume after attachment and writable drain. */
    public function queuePresence(string $topic, callable $produce, int $bytes = 0): void
    {
        if (! $this->isClosed()) {
            $this->presenceBytes += $bytes - ($this->presenceQueue[$topic][1] ?? 0);
            $this->presenceQueue[$topic] = [$produce, $bytes];
            $this->updatePresenceDeadline();
            $this->flushPresence();
        }
    }

    /** Write queued chunks while the connection can accept them. */
    protected function flushPresence(): void
    {
        if ($this->flushingPresence) {
            return;
        }

        $this->flushingPresence = true;
        try {
            while ($this->announcedAttachment && ! $this->isClosed() && $this->pendingBytes() < $this->maxBufferBytes / 2 && ($topic = array_key_first($this->presenceQueue)) !== null) {
                [$produce] = $this->presenceQueue[$topic];
                if ($produce() && ($this->presenceQueue[$topic][0] ?? null) === $produce) {
                    $this->removePresence($topic);
                }
            }
        } finally {
            $this->flushingPresence = false;
        }
    }

    /** Count the snapshot bytes still waiting to be written. */
    public function queuedPresenceBytes(): int
    {
        return $this->presenceBytes;
    }

    /** Write one chunk and renew the deadline for the remaining queue. */
    public function writePresenceChunk(string $topic, string $frame): bool
    {
        if (! $this->stream->isWritable()) {
            return false;
        }

        $bytes = strlen($frame);
        $this->presenceQueue[$topic][1] -= $bytes;
        $this->presenceBytes -= $bytes;
        $this->cancelPresenceDeadline();
        $this->updatePresenceDeadline();
        $this->sendImmediately($frame);

        return true;
    }

    private function removePresence(string $topic): void
    {
        $this->presenceBytes -= $this->presenceQueue[$topic][1] ?? 0;
        unset($this->presenceQueue[$topic]);
        $this->updatePresenceDeadline();
    }

    private function updatePresenceDeadline(): void
    {
        if ($this->presenceBytes === 0) {
            $this->cancelPresenceDeadline();
        } elseif ($this->presenceDeadline === null) {
            $this->presenceDeadline = $this->loop->addTimer(self::PRESENCE_STALL_SECONDS, function (): void {
                $this->presenceDeadline = null;
                $this->metrics?->increment('murmur_slow_consumers_total');
                $this->close('slow_consumer');
            });
        }
    }

    private function cancelPresenceDeadline(): void
    {
        if ($this->presenceDeadline !== null) {
            $this->loop->cancelTimer($this->presenceDeadline);
            $this->presenceDeadline = null;
        }
    }

    /**
     * The live events and heartbeat frames held until replay finishes, or null once delivery is live.
     *
     * @var list<array{Event, string}|string>|null
     */
    protected ?array $held = [];

    /**
     * The number of bytes queued while replay is pending.
     */
    protected int $heldBytes = 0;

    /**
     * The highest numbered frame written to the subscriber once delivery starts.
     */
    protected ?EventId $lastWrittenId = null;

    /** The sample that bounds late live entries for fresh topics. */
    protected ?EventId $freshTail = null;

    /** @var list<string> */
    protected array $freshTopics = [];

    /**
     * Create a held connection with the subscriber's requested replay cursor.
     */
    public function __construct(
        WritableStreamInterface $stream,
        int $maxBufferBytes = 1048576,
        protected ?EventId $cursor = null,
        ?Metrics $metrics = null,
        ?string $id = null,
        ?LoopInterface $loop = null,
    ) {
        $this->loop = $loop ?? Loop::get();
        $this->handle = bin2hex(random_bytes(16));
        parent::__construct($stream, $maxBufferBytes, $metrics, $id);
    }

    /** Resume presence after updating the inherited backpressure state. */
    protected function handleDrain(): void
    {
        parent::handleDrain();
        $this->flushPresence();
    }

    /**
     * Hold incoming hub frames during replay and send them directly afterward.
     */
    public function send(string $frame): void
    {
        if ($this->held === null) {
            parent::send($frame);

            return;
        }

        $this->hold($frame, strlen($frame));
    }

    /**
     * Use an unnumbered heartbeat when held or when the hub is behind this connection's cursor.
     */
    public function sendHeartbeat(EventId $position, string $frame, string $fallback): void
    {
        if ($this->held !== null || ($this->lastWrittenId !== null && $position->compare($this->lastWrittenId) < 0)) {
            $this->send($fallback);

            return;
        }

        $this->lastWrittenId = $position;
        parent::sendHeartbeat($position, $frame, $fallback);
    }

    /**
     * Hold an unseen live event during replay or write it directly afterward.
     *
     * @throws \JsonException
     */
    public function sendEvent(Event $event, ?string $frame = null, ?Closure $marked = null): void
    {
        if ($this->held === null && ($this->closed || $this->excludesPosition($event))) {
            return;
        }

        $frame = $this->eventFrame($event, $frame, $marked);

        if ($frame === null) {
            return;
        }

        if ($this->held === null) {
            $this->writeEvent($event, $frame);

            return;
        }

        $this->hold([$event, $frame], strlen($frame));
    }

    /**
     * Write an initial protocol frame ahead of replay and the held live events.
     */
    public function sendImmediately(string $frame): void
    {
        parent::send($frame);
    }

    /** Invoke a listener once replay and held frames have been released. */
    public function whenAttached(callable $listener): void
    {
        if ($this->isAttached()) {
            $listener();
        } elseif (! $this->isClosed()) {
            $this->attachListeners[] = $listener;
        }
    }

    /** Get the write cursor that bounds subsequent numbered delivery. */
    public function deliveryPosition(): ?EventId
    {
        return $this->lastWrittenId;
    }

    /**
     * Determine whether replay is complete and live delivery has started.
     */
    public function isAttached(): bool
    {
        return $this->held === null && ! $this->isClosed();
    }

    /**
     * Write replay and eligible held events, acknowledge attachment, and release the remaining frames.
     *
     * @param  list<string>  $fresh
     *
     * @throws \JsonException
     */
    public function release(?Replay $replay = null, array $fresh = [], bool $hasNonFreshTopics = true): void
    {
        if ($this->held === null) {
            return;
        }

        $tail = $replay?->tail;

        if ($this->cursor !== null && $tail !== null) {
            $this->lastWrittenId = $this->cursor->compare($tail) <= 0 ? $this->cursor : $tail;
        }

        $frames = [];
        $bytes = 0;
        $gap = $this->cursor !== null && ($replay?->gap ?? false);

        foreach ($replay?->events ?? [] as $event) {
            $frame = $this->eventFrame($event);

            if ($frame === null) {
                continue;
            }

            $bytes += strlen($frame);

            if ($bytes > $this->maxBufferBytes / 2) {
                $gap = true;
                $frames = [];

                break;
            }

            $frames[] = [$event, $frame];
        }

        if ($gap) {
            $this->sendImmediately(Frame::gap());
        }

        foreach ($frames as [$event, $frame]) {
            $this->writeEvent($event, $frame, replayed: true);
        }

        if ($this->cursor === null && $tail !== null) {
            foreach ($this->held ?? [] as $item) {
                if (! is_array($item)) {
                    continue;
                }

                [$event, $frame] = $item;

                if ($event->id !== null && $event->id->compare($tail) <= 0 && ! in_array($event->topic, $fresh, true)) {
                    $this->writeEvent($event, $frame);
                }
            }
        }

        $position = $replay?->livePosition;
        if ($this->cursor === null && $hasNonFreshTopics && $position !== null && $tail !== null && $position->compare($tail) < 0) {
            if ($fresh !== []) {
                $this->freshTail = $tail;
                $this->freshTopics = $fresh;
            }

            $tail = $position;
        }

        if ($tail !== null && ($this->lastWrittenId === null || $tail->compare($this->lastWrittenId) > 0)) {
            $this->lastWrittenId = $tail;
        }

        $this->sendImmediately(Frame::attached($this->lastWrittenId));
        if (! in_array(Frame::gap(), $this->held ?? [], true)) {
            $this->announcedAttachment = true;
            $this->flushPresence();
        }

        for ($index = 0; isset($this->held[$index]); $index++) {
            $item = $this->held[$index];

            if (is_array($item)) {
                [$event, $frame] = $item;
                $this->writeEvent($event, $frame);
            } elseif (! $gap || $item !== Frame::gap()) {
                $this->sendImmediately($item);
            }
        }

        $this->held = null;
        $this->heldBytes = 0;
        $this->announcedAttachment = true;
        $this->flushPresence();

        $listeners = $this->attachListeners;
        $this->attachListeners = [];
        foreach ($listeners as $listener) {
            if ($this->isClosed()) {
                break;
            }
            $listener();
        }
    }

    /**
     * Check the delivered position and the sampled boundary for fresh topics.
     */
    protected function excludesPosition(Event $event): bool
    {
        return $event->id !== null && (
            ($this->lastWrittenId !== null && $event->id->compare($this->lastWrittenId) <= 0)
            || ($this->freshTail !== null && $event->id->compare($this->freshTail) <= 0 && in_array($event->topic, $this->freshTopics, true))
        );
    }

    /**
     * Write an unseen event and advance the cursor for the rest of the connection.
     */
    protected function writeEvent(Event $event, string $frame, bool $replayed = false): void
    {
        if ($this->closed || $this->excludesPosition($event)) {
            return;
        }

        $this->lastWrittenId = $event->id ?? $this->lastWrittenId;
        if ($this->freshTail !== null && $this->lastWrittenId?->compare($this->freshTail) >= 0) {
            $this->freshTail = null;
            $this->freshTopics = [];
        }
        if (isset($this->presenceCounts[$event->topic]) && in_array($event->name, ['murmur.presence.joined', 'murmur.presence.left'], true)) {
            $this->presenceCounts[$event->topic]++;
        }
        $this->writeEventFrame($frame, $replayed);
    }

    /**
     * Queue an event or heartbeat, closing the connection if the queue exceeds its byte limit.
     *
     * @param  array{Event, string}|string  $item
     */
    protected function hold(array|string $item, int $bytes): void
    {
        $this->heldBytes += $bytes;

        if ($this->heldBytes > $this->maxBufferBytes) {
            $this->metrics?->increment('murmur_slow_consumers_total');
            $this->close('slow_consumer');

            return;
        }

        $this->held[] = $item;
    }

    /**
     * Discard the held events and frames and close the stream.
     */
    public function close(string $reason = 'client'): void
    {
        $this->held = null;
        $this->heldBytes = 0;
        $this->presenceQueue = [];
        $this->presenceBytes = 0;
        $this->cancelPresenceDeadline();
        $this->presenceCounts = [];
        $this->attachListeners = [];

        parent::close($reason);
    }
}
