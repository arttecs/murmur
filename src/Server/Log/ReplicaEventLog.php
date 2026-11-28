<?php

namespace Arttecs\Murmur\Server\Log;

use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\EventId;
use InvalidArgumentException;
use LogicException;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;
use RuntimeException;

/**
 * Keep the supervisor's history using its assigned identifiers.
 *
 * @internal
 */
class ReplicaEventLog extends MemoryEventLog
{
    /** The latest position applied to the replica. */
    protected ?EventId $position = null;

    /** Whether the initial history and queued catch-up frames have arrived. */
    protected bool $bootstrapped = false;

    /** A waiter for the end of bootstrap, allocated only when needed. */
    protected ?Deferred $bootstrap = null;

    /** Set the capacity without allocating an ID generator. */
    public function __construct(int $capacity)
    {
        if ($capacity < 1) {
            throw new InvalidArgumentException('The event log capacity must be at least 1.');
        }

        $this->capacity = $capacity;
        $this->floor = new EventId(0, 0);
    }

    /** Set the initial replay floor exactly once. */
    public function initialize(EventId $floor): void
    {
        if (! $this->closed && $this->position === null) {
            $this->position = $this->floor = $floor;
        }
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

    /** Release listeners and fail any wait for an incomplete snapshot. */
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
