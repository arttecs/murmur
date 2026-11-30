<?php

namespace Arttecs\Murmur\Server\Process;

use Arttecs\Murmur\Server\EventIdGenerator;

/**
 * Retain complete publish frames that overlap the replay window.
 *
 * @internal
 */
class BatchLog
{
    /** Frames indexed by monotonically increasing batch position. */
    protected array $frames = [];

    /** Number of events across the retained batches. */
    protected int $count = 0;

    /** Number of events ever appended. */
    protected int $total = 0;

    /** Position of the first retained batch. */
    protected int $oldest = 0;

    /** Position of the next append. */
    protected int $head = 0;

    /** ID immediately preceding the first retained batch. */
    protected string $floor;

    /** Latest event position, including events trimmed from retention. */
    protected string $position;

    /** Create the log and reserve its initial floor ID. */
    public function __construct(protected int $capacity, protected EventIdGenerator $ids = new EventIdGenerator)
    {
        $this->position = $this->floor = (string) $ids->next();
    }

    /** Maximum number of retained events, apart from a single oversized batch. */
    public function capacity(): int
    {
        return $this->capacity;
    }

    /** Assign IDs and retain one frame containing the original payload bytes. */
    public function append(array $message, int $frameLimit = PHP_INT_MAX): ?array
    {
        $ids = [];
        foreach ($message['topics'] as $topic) {
            $ids[] = (string) $this->ids->next();
        }

        $count = count($ids);
        $tail = $ids[$count - 1];
        $frame = Channel::encode([
            'type' => 'batch',
            'topics' => $message['topics'],
            'ids' => $ids,
            'name' => $message['name'],
            'except' => $message['except'] ?? null,
            'data' => $message['data'],
        ]);
        if (strlen($frame) > $frameLimit) {
            return null;
        }

        $this->position = $tail;
        $this->frames[$this->head++] = [$frame, $count, $tail, $this->total];
        $this->count += $count;
        $this->total += $count;

        while ($this->count - $this->frames[$this->oldest][1] >= $this->capacity) {
            [, $removed, $this->floor] = $this->frames[$this->oldest];
            $this->count -= $removed;
            unset($this->frames[$this->oldest++]);
        }

        return $ids;
    }

    /** Read the replay starting position and its floor. */
    public function start(): array
    {
        return [$this->oldest, $this->floor];
    }

    /** Get the last assigned event ID, or the initial floor. */
    public function position(): string
    {
        return $this->position;
    }

    /** Read the next append position. */
    public function head(): int
    {
        return $this->head;
    }

    /**
     * Count the events a reader at the cursor can let pass before it falls off retained history.
     *
     * A batch stays until the events after it reach the capacity, so its own events do not count.
     * A reader at the head, or one that already fell off, reports the full capacity.
     */
    public function room(int $cursor): int
    {
        $frame = $this->frames[$cursor] ?? null;

        return $frame === null ? $this->capacity : max(0, $this->capacity - 1 - $this->total + $frame[3] + $frame[1]);
    }

    /** Read a retained wire frame. */
    public function frame(int $position): ?string
    {
        return $this->frames[$position][0] ?? null;
    }
}
