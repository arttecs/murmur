<?php

namespace Arttecs\Murmur\Server\Process;

use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\Log\ReplicaEventLog;
use Arttecs\Murmur\Server\Relay\ChannelSubscriptionRelay;
use React\EventLoop\LoopInterface;
use React\Promise\PromiseInterface;
use RuntimeException;

/**
 * Bootstrap a worker replica and forward validated publish batches.
 *
 * @internal
 */
class WorkerBus
{
    /** Bound the time an HTTP publisher waits for acknowledgement. */
    protected const PUBLISH_TIMEOUT = 5.0;

    /** Stop accepting a publish one second before its acknowledgement timeout. */
    protected const PUBLISH_DEADLINE_NS = 4_000_000_000;

    /** Maximum buffered bytes for worker requests to the supervisor. */
    protected const OUTBOUND_BYTES = 8_388_608;

    /** The tracker for publisher acknowledgements. */
    protected PendingRequests $requests;

    /** Wire the worker's replica and optional relay to the channel. */
    public function __construct(
        protected Channel $channel,
        LoopInterface $loop,
        protected ReplicaEventLog $log,
        protected ?ChannelSubscriptionRelay $relay = null,
        int $outboundBytes = self::OUTBOUND_BYTES,
        protected float $barrierTimeout = 5.0,
    ) {
        $channel->limitBacklog($outboundBytes);
        $this->requests = new PendingRequests($loop, $channel);
        $this->log->setBarrier($this->barrier(...));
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
     * @return PromiseInterface<list<string>|504|null>
     */
    public function publish(array $events): PromiseInterface
    {
        $event = reset($events);
        $count = count($events);

        return $this->requests->send([
            'type' => 'publish',
            'deadline' => hrtime(true) + self::PUBLISH_DEADLINE_NS,
            'topics' => array_map(static fn (Event $event): string => $event->topic, array_values($events)),
            'name' => $event->name,
            'data' => json_encode($event->data, JSON_THROW_ON_ERROR | JSON_PRESERVE_ZERO_FRACTION | JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_LINE_TERMINATORS),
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
        }, lost: 504);
    }

    /** Wait for all batches committed before the supervisor receives the barrier. */
    protected function barrier(): PromiseInterface
    {
        return $this->requests->send(
            ['type' => 'barrier'],
            $this->barrierTimeout,
            static fn (array $message): bool => ($message['type'] ?? null) === 'barrier_done',
        )->then(static function (?bool $arrived): void {
            if ($arrived !== true) {
                throw new RuntimeException('The Murmur replica could not synchronize replay.');
            }
        });
    }

    /** Apply replica messages in pipe order and route responses. */
    protected function receive(array $message): void
    {
        $type = $message['type'] ?? null;
        if ($type === 'reset' && ($floor = WorkerProtocol::id($message['floor'] ?? null)) !== null) {
            $this->log->reset($floor);
        } elseif ($type === 'batch') {
            $this->log->applyBatch($message);
        } elseif ($type === 'caught_up') {
            $this->log->finishBootstrap();
        } elseif ($type === 'published') {
            $this->requests->receive($message, $message['ids'] ?? null);
        } elseif ($type === 'barrier_done') {
            $this->requests->receive($message, true);
        } else {
            $this->relay?->receive($message);
        }
    }
}
