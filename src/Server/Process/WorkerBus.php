<?php

namespace Arttecs\Murmur\Server\Process;

use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\Log\ReplicaEventLog;
use Arttecs\Murmur\Server\Relay\ChannelSubscriptionRelay;
use React\EventLoop\LoopInterface;
use React\Promise\PromiseInterface;

/**
 * Bootstrap a worker replica and forward validated publish batches.
 *
 * @internal
 */
class WorkerBus
{
    /** Bound the time an HTTP publisher waits for acknowledgement. */
    protected const PUBLISH_TIMEOUT = 5.0;

    /** The tracker for publisher acknowledgements. */
    protected PendingRequests $requests;

    /** Wire the worker's replica and optional relay to the channel. */
    public function __construct(
        protected Channel $channel,
        LoopInterface $loop,
        protected ReplicaEventLog $log,
        protected ?ChannelSubscriptionRelay $relay = null,
    ) {
        $this->requests = new PendingRequests($loop, $channel);
        $channel->receive($this->receive(...));
        $channel->onClose(function (): void {
            $this->requests->close();
            $this->log->close();
        });
    }

    /**
     * Send all validated topics with the common payload in one frame.
     *
     * @param  non-empty-array<array-key, Event>  $events
     * @return PromiseInterface<list<string>|null>
     */
    public function publish(array $events): PromiseInterface
    {
        $event = reset($events);
        $count = count($events);

        return $this->requests->send([
            'type' => 'publish',
            'topics' => array_map(static fn (Event $event): string => $event->topic, array_values($events)),
            'name' => $event->name,
            'data' => json_encode($event->data, JSON_THROW_ON_ERROR),
            'except' => $event->except,
        ], self::PUBLISH_TIMEOUT, static function (array $message) use ($count): bool {
            $ids = $message['ids'] ?? null;
            if (! is_array($ids) || ! array_is_list($ids) || count($ids) !== $count) {
                return false;
            }

            $previous = null;
            foreach ($ids as $value) {
                $id = WorkerProtocol::id($value);
                if ($id === null || ($previous !== null && $id->compare($previous) <= 0)) {
                    return false;
                }
                $previous = $id;
            }

            return true;
        });
    }

    /** Apply replica messages in pipe order and route responses. */
    protected function receive(array $message): void
    {
        $type = $message['type'] ?? null;
        if ($type === 'snapshot' && ($floor = WorkerProtocol::id($message['floor'] ?? null)) !== null) {
            $this->log->initialize($floor);
        } elseif ($type === 'event' && ($events = WorkerProtocol::events($message, true)) !== null) {
            $this->log->apply($events[0]);
        } elseif ($type === 'snapshot_end') {
            $this->log->finishBootstrap();
        } elseif ($type === 'published') {
            $this->requests->receive($message, $message['ids'] ?? null);
        } else {
            $this->relay?->receive($message);
        }
    }
}
