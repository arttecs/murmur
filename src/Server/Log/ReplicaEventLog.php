<?php

namespace Arttecs\Murmur\Server\Log;

use Arttecs\Murmur\Server\ErrorReporter;
use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\Process\WorkerProtocol;
use Closure;
use InvalidArgumentException;
use LogicException;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;
use RuntimeException;
use Throwable;

/**
 * Keep the supervisor's history using its assigned identifiers.
 *
 * @internal
 */
class ReplicaEventLog extends MemoryEventLog
{
    /** The latest position applied to the replica. */
    protected ?EventId $position = null;

    /** Whether the initial cursor has reached the head of the batch log. */
    protected bool $bootstrapped = false;

    /** A waiter for the end of bootstrap, allocated only when needed. */
    protected ?Deferred $bootstrap = null;

    /** Request synchronization when a replay cursor is ahead of this replica. */
    protected ?Closure $barrier = null;

    /** Register the supervisor barrier transport. */
    public function setBarrier(Closure $barrier): void
    {
        $this->barrier = $barrier;
    }

    /** Synchronize with the supervisor before sampling a potentially stale tail. */
    public function since(EventId $after, array $topics, int $limit, ?callable $filter = null): PromiseInterface
    {
        if ($this->barrier !== null && ($this->position === null || $after->compare($this->position) > 0)) {
            return ($this->barrier)()->then(fn () => parent::since($after, $topics, $limit, $filter));
        }

        return parent::since($after, $topics, $limit, $filter);
    }

    /** Discard the old ring and notify live clients of a lost range. */
    public function reset(EventId $floor): void
    {
        if ($this->closed) {
            return;
        }

        $this->position = $this->floor = $floor;
        $this->events = $this->topicPositions = $this->topicHeads = [];
        $this->next = $this->sequence = 0;
        foreach ($this->bootstrapped ? $this->gapListeners : [] as $listener) {
            try {
                $listener();
            } catch (Throwable $error) {
                ErrorReporter::report($error);
            }
        }
    }

    /** Apply a wire batch with one shared decoded payload. */
    public function applyBatch(array $message): void
    {
        $events = WorkerProtocol::events($message);
        if ($events === null) {
            ErrorReporter::report(new RuntimeException('The Murmur replica could not decode a supervisor batch.'));

            return;
        }

        foreach ($events as $event) {
            $this->apply($event);
        }
    }

    /** Set the capacity without allocating an ID generator. */
    public function __construct(int $capacity)
    {
        if ($capacity < 1) {
            throw new InvalidArgumentException('The event log capacity must be at least 1.');
        }

        $this->capacity = $capacity;
        $this->floor = new EventId(0, 0);
    }

    /** Accept only assigned events in strictly increasing order. */
    public function apply(Event $event): void
    {
        if (! $this->closed && $this->position !== null && $event->id !== null && $event->id->compare($this->position) > 0) {
            $this->position = $event->id;
            $this->store($event, $this->bootstrapped);
        }
    }

    /** Allow the server to bind when the complete history is present. */
    public function finishBootstrap(): void
    {
        if (! $this->closed && $this->position !== null) {
            $this->bootstrapped = true;
            $this->bootstrap?->resolve(null);
        }
    }

    /** Wait for the supervisor to finish sending the initial history. */
    public function ready(): PromiseInterface
    {
        return $this->closed || $this->bootstrapped
            ? parent::ready()
            : ($this->bootstrap ??= new Deferred)->promise();
    }

    /** Report readiness only once the replica can serve current history. */
    public function healthy(): bool
    {
        return $this->bootstrapped && parent::healthy();
    }

    /** Release listeners and fail any wait for initial catch-up. */
    public function close(): void
    {
        parent::close();
        $this->bootstrap?->reject(new RuntimeException('The Murmur replica closed during bootstrap.'));
    }

    /** Refuse to assign an identifier on a worker. */
    public function append(Event $event): Event
    {
        throw new LogicException('Only the Murmur supervisor can append to this log.');
    }
}
