<?php

namespace Arttecs\Murmur\Server\Process;

use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\Log\ReplicaEventLog;
use Arttecs\Murmur\Server\Relay\ChannelSubscriptionRelay;
use Closure;
use React\EventLoop\LoopInterface;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;
use RuntimeException;

use function React\Promise\resolve;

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

    /** Concurrent presence operations, in a separate pool from publishes. */
    public const PRESENCE_PENDING = 2048;

    /** Concurrent whisper admissions. */
    public const WHISPER_PENDING = 32;

    /** Bytes reserved for pending whisper payloads, allowing one larger payload. */
    protected const WHISPER_PENDING_BYTES = 262_144;

    /** Cooldown after an unsuccessful admission. */
    protected const WHISPER_RETRY_NS = 10_000_000;

    /** Concurrent publish requests. */
    protected const PUBLISH_PENDING = 2048;

    /** Payload bytes in outstanding whisper requests. */
    protected int $pendingWhisperBytes = 0;

    /** Outstanding whisper requests. */
    protected int $pendingWhispers = 0;

    /** Earliest monotonic retry time. */
    protected int $whisperRetryAt = 0;

    /** Consumer of a whisper delivery. */
    protected ?Closure $receiveWhisper = null;

    /** Consumer of per-destination delivery drops. */
    protected ?Closure $recordWhisperDrops = null;

    /** Separate tracker for presence operations. */
    protected PendingRequests $presenceRequests;

    /** Separate tracker for ephemeral requests. */
    protected PendingRequests $whisperRequests;

    /** The tracker for publisher acknowledgements. */
    protected PendingRequests $requests;

    /** Whether a replay barrier is waiting for the supervisor. */
    protected bool $barrierInFlight = false;

    /** Waiters admitted since the current barrier was sent. */
    protected ?Deferred $pendingBarrier = null;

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
        $this->presenceRequests = new PendingRequests($loop, $channel);
        $this->whisperRequests = new PendingRequests($loop, $channel);
        $this->log->setBarrier($this->barrier(...));
        $channel->receive($this->receive(...));
        $channel->onClose(function (): void {
            $this->requests->close();
            $this->presenceRequests->close();
            $this->whisperRequests->close();
            $this->log->close();
        });
    }

    /**
     * Send all validated topics with the common payload in one frame.
     *
     * A client hint budgets 80% for acceptance and 90% for answering, measured
     * from when the worker received the request. Both budgets are capped.
     *
     * @param  non-empty-array<array-key, Event>  $events
     * @return PromiseInterface<list<string>|503|504|null>
     */
    public function publish(array $events, ?int $timeoutMs = null, ?int $started = null): PromiseInterface
    {
        $event = reset($events);
        $count = count($events);

        $data = json_encode($event->data, JSON_THROW_ON_ERROR | JSON_PRESERVE_ZERO_FRACTION | JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_LINE_TERMINATORS);
        $now = hrtime(true);
        $started ??= $now;
        $deadline = $timeoutMs === null ? $now + self::PUBLISH_DEADLINE_NS
            : $started + min(self::PUBLISH_DEADLINE_NS, (int) ($timeoutMs * 800_000.0));
        $timeout = $timeoutMs === null ? self::PUBLISH_TIMEOUT
            : min(self::PUBLISH_TIMEOUT, $timeoutMs * 0.0009) - ($now - $started) / 1e9;

        return $this->requests->send([
            'type' => 'publish',
            'deadline' => $deadline,
            'topics' => array_map(static fn (Event $event): string => $event->topic, array_values($events)),
            'name' => $event->name,
            'data' => $data,
            'except' => $event->except,
        ], $timeout, static function (array $message) use ($count): bool {
            if (($message['type'] ?? null) === 'rejected') {
                return true;
            }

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
        }, lost: 504, maxPending: self::PUBLISH_PENDING);
    }

    /** Register delivery and drop consumers. */
    public function listenForWhispers(Closure $receive, ?Closure $recordDrops = null): void
    {
        $this->receiveWhisper = $receive;
        $this->recordWhisperDrops = $recordDrops;
    }

    /** Check whether new ephemeral requests can be sent. */
    public function canWhisper(): bool
    {
        return $this->channel->canSend(1) && $this->pendingWhispers < self::WHISPER_PENDING && hrtime(true) >= $this->whisperRetryAt;
    }

    /** Submit ephemeral traffic directly with no retry queue. */
    public function whisper(string $message, float $timeout): PromiseInterface
    {
        $bytes = strlen($message);
        if (! $this->canWhisper() || $this->pendingWhisperBytes + $bytes > max(self::WHISPER_PENDING_BYTES, $bytes)
            || ! $this->channel->canSendWithReserve($bytes, self::WHISPER_PENDING_BYTES)) {
            return resolve(0);
        }

        $this->pendingWhispers++;
        $this->pendingWhisperBytes += $bytes;

        return $this->whisperRequests->send([
            'type' => 'whisper_send', 'data' => $message,
            'deadline' => hrtime(true) + (int) ($timeout * 1e9),
        ], $timeout, static fn (array $reply): bool => ($reply['type'] ?? null) === 'whisper_result'
            && is_bool($reply['accepted'] ?? null))
            ->then(function (?bool $accepted): int {
                if ($accepted !== true) {
                    $this->whisperRetryAt = hrtime(true) + self::WHISPER_RETRY_NS;
                }

                return (int) $accepted;
            })
            ->finally(function () use ($bytes): void {
                $this->pendingWhispers--;
                $this->pendingWhisperBytes -= $bytes;
            });
    }

    /** Send a bounded presence operation. The tracker retries a failed leave. */
    public function presence(array $operation): PromiseInterface
    {
        return $this->presenceRequests->send($operation + ['deadline' => hrtime(true) + self::PUBLISH_DEADLINE_NS],
            static::PUBLISH_TIMEOUT, static fn (array $message): bool => ($message['type'] ?? null) === 'presence_result',
            lost: false, maxPending: self::PRESENCE_PENDING);
    }

    /** Whether the supervisor channel can still send requests. */
    public function connected(): bool
    {
        return $this->channel->writable();
    }

    /** Wait for all batches committed before the supervisor receives the barrier. */
    protected function barrier(): PromiseInterface
    {
        $waiter = $this->pendingBarrier ??= new Deferred;
        $this->sendBarrier();

        return $waiter->promise();
    }

    /** Send the next barrier once the current generation has settled. */
    protected function sendBarrier(): void
    {
        if ($this->barrierInFlight || $this->pendingBarrier === null) {
            return;
        }

        $waiter = $this->pendingBarrier;
        $this->pendingBarrier = null;
        $this->barrierInFlight = true;
        $this->requests->send(
            ['type' => 'barrier'],
            $this->barrierTimeout,
            static fn (array $message): bool => ($message['type'] ?? null) === 'barrier_done',
        )->then(function (?bool $arrived) use ($waiter): void {
            if ($arrived === true) {
                $waiter->resolve(null);
            } else {
                $waiter->reject(new RuntimeException('The Murmur replica could not synchronize replay.'));
            }
            $this->barrierInFlight = false;
            $this->sendBarrier();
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
        } elseif ($type === 'whisper_result') {
            $drops = $message['drops'] ?? 0;
            if (is_int($drops) && $drops > 0 && $this->recordWhisperDrops !== null) {
                ($this->recordWhisperDrops)($drops);
            }
            $this->whisperRequests->receive($message, $message['accepted'] ?? null);
        } elseif ($type === 'whisper' && is_string($message['data'] ?? null)) {
            if ($this->receiveWhisper !== null) {
                ($this->receiveWhisper)($message['data']);
            }
        } elseif ($type === 'presence_result') {
            $this->presenceRequests->receive($message, $message);
        } elseif ($type === 'rejected') {
            $this->requests->receive($message, 503);
        } elseif ($type === 'barrier_done') {
            $this->requests->receive($message, true);
        } else {
            $this->relay?->receive($message);
        }
    }
}
