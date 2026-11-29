<?php

namespace Arttecs\Murmur\Server;

use Arttecs\Murmur\Server\Http\HeldConnection;
use Arttecs\Murmur\Server\Presence\PresenceTracker;
use Arttecs\Murmur\Server\Sse\Frame;
use InvalidArgumentException;
use SplObjectStorage;
use Throwable;

/**
 * Distribute server-sent events to subscribed connections.
 *
 * @internal
 */
class Hub
{
    /**
     * The connections subscribed to each topic.
     *
     * @var array<string, Connection|SplObjectStorage<Connection, null>>
     */
    protected array $topics = [];

    private ConnectionCloseListener $closeListener;

    /**
     * The topics subscribed to by each connection.
     *
     * @var SplObjectStorage<Connection, HubSubscription>
     */
    protected SplObjectStorage $connections;

    /**
     * The connections grouped by heartbeat slice.
     *
     * @var list<SplObjectStorage<Connection, null>>
     */
    protected array $heartbeatBuckets = [];

    /**
     * The index of the next heartbeat bucket to send.
     */
    protected int $nextHeartbeatSlice = 0;

    /**
     * The newest event identifier dispatched across all topics.
     */
    protected ?EventId $lastDispatchedId = null;

    /**
     * Create a hub with no connections.
     *
     * @throws InvalidArgumentException
     */
    public function __construct(
        protected ?Metrics $metrics = null,
        protected ?LifecycleRecorder $lifecycle = null,
        int $heartbeatSlices = 1,
        protected ?PresenceTracker $presence = null,
    ) {
        if ($heartbeatSlices < 1) {
            throw new InvalidArgumentException('The hub needs at least one heartbeat slice.');
        }

        $this->connections = new SplObjectStorage;
        $this->closeListener = new ConnectionCloseListener(function (string $reason, Connection $connection): void {
            $this->recordClose($connection, $reason);
            $this->detach($connection);
            if ($connection instanceof HeldConnection) {
                $this->presence?->detach($connection, $reason);
            }
        });

        for ($slice = 0; $slice < $heartbeatSlices; $slice++) {
            $this->heartbeatBuckets[] = new SplObjectStorage;
        }
    }

    /**
     * Attach an open connection and replace its topic subscriptions.
     *
     * @param  array<array-key, string>  $topics
     */
    public function attach(Connection $connection, array $topics, array $members = []): void
    {
        if ($connection->isClosed()) {
            return;
        }

        $startedAt = null;
        $change = [];
        if (count($topics) !== 1 || ! array_is_list($topics)) {
            $topics = array_values(array_unique($topics));
        }

        if (isset($this->connections[$connection])) {
            $attachment = $this->connections[$connection];
            $slice = $attachment->slice;
            $startedAt = $attachment->startedAt;
            if ($this->lifecycle !== null) {
                $added = array_values(array_diff($topics, $attachment->topics));
                $removed = array_values(array_diff($attachment->topics, $topics));
                if ($added !== [] || $removed !== []) {
                    $change = compact('added', 'removed');
                }
            }

            $this->removeSubscriptions($connection);
            unset($this->connections[$connection]);
        } else {
            $connection->onClose($this->closeListener);

            if ($this->lifecycle !== null) {
                $startedAt = hrtime(true);
                $this->recordLifecycle($connection, $topics);
            }

            $slice = $this->heartbeatSliceFor();
            $this->heartbeatBuckets[$slice][$connection] = null;
        }

        $this->connections[$connection] = new HubSubscription($topics, $slice, $startedAt);

        foreach ($topics as $topic) {
            $subscribers = $this->topics[$topic] ?? null;

            if ($subscribers === null) {
                $this->topics[$topic] = $connection;

                continue;
            }

            if ($subscribers instanceof Connection) {
                $first = $subscribers;
                $subscribers = new SplObjectStorage;
                $subscribers[$first] = null;
                $this->topics[$topic] = $subscribers;
            }

            $subscribers[$connection] = null;
        }

        if ($connection instanceof HeldConnection) {
            $this->presence?->update($connection, $topics, $members);
        }

        if ($change !== []) {
            $this->recordLifecycle($connection, $topics, $change);
        }
    }

    /**
     * Record the close of an attached connection.
     */
    protected function recordClose(Connection $connection, string $reason): void
    {
        $attachment = $this->connections[$connection] ?? null;
        $startedAt = $attachment?->startedAt;

        if ($startedAt !== null) {
            $this->recordLifecycle($connection, $attachment->topics, [
                'durationSeconds' => (hrtime(true) - $startedAt) / 1_000_000_000.0,
                'reason' => $reason,
            ]);
        }
    }

    /**
     * Enqueue a lifecycle record and count a drop if the queue cannot retain it.
     *
     * @param  list<string>  $topics
     * @param  array{durationSeconds?: float, reason?: string, added?: list<string>, removed?: list<string>}  $details
     */
    protected function recordLifecycle(Connection $connection, array $topics, array $details = []): void
    {
        $dropped = $this->lifecycle->enqueue([
            'connectionId' => $connection->id,
            'topics' => $topics,
            'occurredAt' => time(),
            ...$details,
        ]);

        if ($dropped > 0) {
            $this->metrics?->increment('murmur_lifecycle_dropped_total', $dropped);
        }
    }

    /**
     * Remove a connection and all its topic subscriptions.
     */
    public function detach(Connection $connection): void
    {
        if (! isset($this->connections[$connection])) {
            return;
        }

        $slice = $this->connections[$connection]->slice;
        $this->removeSubscriptions($connection);
        unset($this->connections[$connection], $this->heartbeatBuckets[$slice][$connection]);
    }

    /**
     * Choose the heartbeat slice for a new connection.
     *
     * Only the half of the rotation that fired most recently is eligible, so the
     * first heartbeat arrives between half an interval and a full interval after
     * attachment. The least loaded eligible slice wins, which spreads a burst of
     * connections, and a connection keeps its slice for life so its cadence never shifts.
     */
    protected function heartbeatSliceFor(): int
    {
        $count = count($this->heartbeatBuckets);
        $chosen = null;

        for ($age = 0; $age < max(1, intdiv($count, 2)); $age++) {
            $slice = (($this->nextHeartbeatSlice - 1 - $age) % $count + $count) % $count;

            if ($chosen === null || count($this->heartbeatBuckets[$slice]) < count($this->heartbeatBuckets[$chosen])) {
                $chosen = $slice;
            }
        }

        return $chosen;
    }

    /**
     * Remove a connection from each subscribed topic.
     */
    protected function removeSubscriptions(Connection $connection): void
    {
        foreach ($this->connections[$connection]->topics as $topic) {
            $subscribers = $this->topics[$topic];

            if ($subscribers instanceof Connection) {
                unset($this->topics[$topic]);

                continue;
            }

            unset($subscribers[$connection]);

            if (count($subscribers) === 1) {
                $subscribers->rewind();
                $this->topics[$topic] = $subscribers->current();
            }
        }
    }

    /**
     * Send an event frame to the connections subscribed to its topic.
     *
     * @throws \JsonException
     */
    public function dispatch(Event $event): void
    {
        $this->metrics?->increment('murmur_events_received_total');
        $connections = $this->topics[$event->topic] ?? null;

        if ($connections !== null && $this->allowsEvent($event)) {
            $frame = Frame::event($event);
            $marked = null;
            $encodeMarked = $event->exceptTab === null ? null : function () use ($event, &$marked): string {
                return $marked ??= Frame::event($event, $event->exceptTab);
            };
            $this->sendTo($connections, fn (Connection $connection) => $connection->sendEvent($event, $frame, $encodeMarked));
        }

        if ($event->id !== null && ($this->lastDispatchedId === null || $event->id->compare($this->lastDispatchedId) > 0)) {
            $this->lastDispatchedId = $event->id;
        }
    }

    /** Determine whether this node has any subscribers to a topic. */
    public function hasSubscribers(string $topic): bool
    {
        return isset($this->topics[$topic]);
    }

    /** Dispatch an ephemeral frame, excluding only the stream that sent it. */
    public function dispatchWhisper(string $topic, string $handle, string $frame): void
    {
        $connections = $this->topics[$topic] ?? null;
        if ($connections !== null) {
            $this->sendTo($connections, function (Connection $connection) use ($handle, $frame): void {
                if ($connection instanceof HeldConnection
                    && $connection->handle !== $handle && $connection->isAttached()) {
                    $connection->sendWhisper($frame);
                }
            });
        }
    }

    /** Suppress membership events from a shared log when this node cannot provide membership. */
    public function allowsEvent(Event $event): bool
    {
        return $this->supportsPresence() || ! str_starts_with($event->name, 'murmur.presence.');
    }

    /** Whether this hub can create and refresh presence snapshots. */
    public function supportsPresence(): bool
    {
        return $this->presence !== null;
    }

    /**
     * Signal lost history to every attached connection.
     */
    public function gap(): void
    {
        $frame = Frame::gap();
        $this->sendTo($this->connections, fn (Connection $connection) => $connection->send($frame));
        $this->presence?->refresh();
    }

    /**
     * Send a frame to each connection, closing and reporting failed connections.
     *
     * @param  Connection|SplObjectStorage<Connection, mixed>  $connections
     * @param  callable(Connection): void  $send
     */
    protected function sendTo(Connection|SplObjectStorage $connections, callable $send): void
    {
        $snapshot = $connections instanceof Connection ? [$connections] : iterator_to_array($connections, false);

        foreach ($snapshot as $connection) {
            try {
                $send($connection);
            } catch (Throwable $error) {
                ErrorReporter::report($error);

                try {
                    $connection->close('error');
                } catch (Throwable $closeError) {
                    ErrorReporter::report($closeError);
                }
            }
        }
    }

    /**
     * Send a heartbeat to every attached connection.
     */
    public function heartbeat(): void
    {
        $this->heartbeatConnections($this->connections);
    }

    /**
     * Get the number of slices in a heartbeat rotation.
     */
    public function heartbeatSliceCount(): int
    {
        return count($this->heartbeatBuckets);
    }

    /**
     * Send a heartbeat to the next slice of attached connections.
     */
    public function heartbeatSlice(): void
    {
        $slice = $this->nextHeartbeatSlice;
        $this->nextHeartbeatSlice = ($slice + 1) % $this->heartbeatSliceCount();
        $this->heartbeatConnections($this->heartbeatBuckets[$slice]);
    }

    /**
     * Share one numbered heartbeat and one unnumbered fallback across the given connections.
     *
     * @param  SplObjectStorage<Connection, mixed>  $connections
     */
    protected function heartbeatConnections(SplObjectStorage $connections): void
    {
        $position = $this->lastDispatchedId;
        $fallback = Frame::heartbeat();

        if ($position === null) {
            $this->sendTo($connections, fn (Connection $connection) => $connection->send($fallback));

            return;
        }

        $frame = Frame::heartbeat($position);
        $this->sendTo($connections, fn (Connection $connection) => $connection->sendHeartbeat($position, $frame, $fallback));
    }

    /**
     * Get the number of attached connections.
     */
    public function connectionCount(): int
    {
        return count($this->connections);
    }

    /**
     * Get the number of topics with at least one subscriber.
     */
    public function topicCount(): int
    {
        return count($this->topics);
    }

    /**
     * Snapshot the connections in attachment order.
     *
     * @return list<Connection>
     */
    public function connections(): array
    {
        return iterator_to_array($this->connections, false);
    }

    /**
     * Get the last position dispatched by this hub.
     */
    public function position(): ?EventId
    {
        return $this->lastDispatchedId;
    }

    /**
     * Close every attached connection.
     */
    public function closeAll(): void
    {
        foreach (iterator_to_array($this->connections, false) as $connection) {
            $connection->close('shutdown');
        }
    }
}
