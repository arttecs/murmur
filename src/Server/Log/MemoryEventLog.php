<?php

namespace Arttecs\Murmur\Server\Log;

use Arttecs\Murmur\Contracts\EventLog;
use Arttecs\Murmur\Server\ErrorReporter;
use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\EventIdGenerator;
use Arttecs\Murmur\Server\Replay;
use Generator;
use InvalidArgumentException;
use React\Promise\PromiseInterface;
use RuntimeException;
use SplPriorityQueue;
use Throwable;

use function React\Promise\reject;
use function React\Promise\resolve;

/**
 * Store a bounded history of events in memory.
 *
 * @internal
 */
class MemoryEventLog implements EventLog
{
    /**
     * The generator used to assign event identifiers.
     */
    protected EventIdGenerator $ids;

    /**
     * The identifier marking the lower boundary of replayable history.
     */
    protected EventId $floor;

    /**
     * The events held in the circular buffer.
     *
     * @var list<Event>
     */
    protected array $events = [];

    /**
     * The buffer position where the next event will be stored.
     */
    protected int $next = 0;

    /**
     * The sequence number of the next append.
     */
    protected int $sequence = 0;

    /**
     * Append sequences indexed by topic and contiguous topic-local offsets.
     *
     * @var array<string, array<int, int>>
     */
    protected array $topicPositions = [];

    /**
     * The first retained offset for each indexed topic.
     *
     * @var array<string, int>
     */
    protected array $topicHeads = [];

    /**
     * The listeners notified when an event is appended.
     *
     * @var list<callable(Event): void>
     */
    protected array $listeners = [];

    /**
     * The registered gap listeners.
     *
     * @var list<callable(): void>
     */
    protected array $gapListeners = [];

    /**
     * Indicates whether live delivery has been closed.
     */
    protected bool $closed = false;

    /**
     * Create a new in-memory event log.
     *
     * @throws InvalidArgumentException
     */
    public function __construct(protected int $capacity = 10000, ?EventIdGenerator $ids = null)
    {
        if ($capacity < 1) {
            throw new InvalidArgumentException('The event log capacity must be at least 1.');
        }

        $this->ids = $ids ?? new EventIdGenerator;
        $this->floor = $this->ids->next();
    }

    /**
     * Assign an identifier, store the event, and notify listeners.
     */
    public function append(Event $event): Event
    {
        return $this->store($event->withId($this->ids->next()));
    }

    /** Get the capacity of this log. */
    public function capacity(): int
    {
        return $this->capacity;
    }

    /** Get the lower boundary of the retained history. */
    public function retainedFloor(): EventId
    {
        return $this->floor;
    }

    /**
     * Capture the floor and a stable view of the ring without encoding the history.
     *
     * @return array{EventId, Generator<int, Event>}
     */
    public function snapshot(): array
    {
        return [$this->floor, self::orderedEvents($this->events, $this->next, $this->capacity)];
    }

    /**
     * Iterate over a captured ring in append order.
     *
     * @param  list<Event>  $events
     * @return Generator<int, Event>
     */
    protected static function orderedEvents(array $events, int $next, int $capacity): Generator
    {
        $count = count($events);
        $start = $count === $capacity ? $next : 0;

        for ($offset = 0; $offset < $count; $offset++) {
            yield $events[($start + $offset) % $capacity];
        }
    }

    /** Store an event with its assigned identifier and notify listeners. */
    protected function store(Event $event, bool $notify = true): Event
    {
        if (isset($this->events[$this->next])) {
            $evicted = $this->events[$this->next];
            $this->floor = $evicted->id;
            $head = $this->topicHeads[$evicted->topic]++;
            unset($this->topicPositions[$evicted->topic][$head]);

            if ($this->topicPositions[$evicted->topic] === []) {
                unset($this->topicPositions[$evicted->topic], $this->topicHeads[$evicted->topic]);
            }
        }

        $this->events[$this->next] = $event;
        $this->topicHeads[$event->topic] ??= 0;
        $this->topicPositions[$event->topic][] = $this->sequence++;
        $this->next = ($this->next + 1) % $this->capacity;

        foreach ($notify ? $this->listeners : [] as $listener) {
            try {
                $listener($event);
            } catch (Throwable $error) {
                ErrorReporter::report($error);
            }
        }

        return $event;
    }

    /**
     * Get the last appended event ID, if the log contains an event.
     */
    public function position(): ?EventId
    {
        return $this->events[($this->next + $this->capacity - 1) % $this->capacity]->id ?? null;
    }

    /**
     * Replay retained events after the given identifier for the requested topics.
     *
     * @param  list<string>  $topics
     * @param  (callable(Event): bool)|null  $filter
     * @return PromiseInterface<Replay>
     */
    public function since(EventId $after, array $topics, int $limit, ?callable $filter = null): PromiseInterface
    {
        $events = [];
        $count = count($this->events);
        $tail = $count === 0 ? null : $this->events[($this->next + $this->capacity - 1) % $this->capacity]->id;

        if ($topics === []) {
            return resolve(new Replay(false, [], $tail));
        }

        $snapshot = $this->events;
        $gap = $after->compare($this->floor) < 0;

        $queue = new SplPriorityQueue;
        $tails = [];

        foreach (array_unique($topics) as $topic) {
            if (! isset($this->topicPositions[$topic])) {
                continue;
            }

            $positions = $this->topicPositions[$topic];
            $offset = $this->firstAfter($positions, $this->topicHeads[$topic], $after);

            if (isset($positions[$offset])) {
                $tails[$topic] = $positions;
                $queue->insert([$topic, $offset], -$positions[$offset]);
            }
        }

        while (! $queue->isEmpty()) {
            [$topic, $offset] = $queue->extract();
            $event = $snapshot[$tails[$topic][$offset] % $this->capacity];
            $offset++;

            if (isset($tails[$topic][$offset])) {
                $queue->insert([$topic, $offset], -$tails[$topic][$offset]);
            }

            if ($filter === null || $filter($event)) {
                if (count($events) === $limit) {
                    return resolve(new Replay(true, [], $tail));
                }

                $events[] = $event;
            }
        }

        return resolve(new Replay($gap, $events, $tail));
    }

    /**
     * Find the first topic offset strictly after the cursor.
     *
     * @param  array<int, int>  $positions
     */
    protected function firstAfter(array $positions, int $low, EventId $after): int
    {
        $high = array_key_last($positions) + 1;

        while ($low < $high) {
            $middle = $low + intdiv($high - $low, 2);
            $event = $this->events[$positions[$middle] % $this->capacity];

            if ($event->id->compare($after) <= 0) {
                $low = $middle + 1;
            } else {
                $high = $middle;
            }
        }

        return $low;
    }

    /**
     * Register a listener that receives events with their assigned identifiers.
     *
     * @param  callable(Event): void  $listener
     */
    public function subscribe(callable $listener): void
    {
        if (! $this->closed) {
            $this->listeners[] = $listener;
        }
    }

    /**
     * Register a listener for history lost during live delivery.
     *
     * @param  callable(): void  $listener
     */
    public function onGap(callable $listener): void
    {
        if (! $this->closed) {
            $this->gapListeners[] = $listener;
        }
    }

    /**
     * Indicate that the in-memory log can deliver live events immediately.
     *
     * @return PromiseInterface<null>
     */
    public function ready(): PromiseInterface
    {
        return $this->closed ? reject(new RuntimeException('The in-memory event log is closed.')) : resolve(null);
    }

    /**
     * Report whether the log is open for live delivery.
     */
    public function healthy(): bool
    {
        return ! $this->closed;
    }

    /**
     * Stop delivering live events and drop all registered listeners.
     */
    public function close(): void
    {
        $this->closed = true;
        $this->listeners = [];
        $this->gapListeners = [];
    }
}
