<?php

namespace Arttecs\Murmur\Server\Relay;

use Arttecs\Murmur\Contracts\SubscriptionRelay;
use Arttecs\Murmur\Server\ErrorReporter;
use Closure;
use Clue\React\Redis\Client;
use Clue\React\Redis\Factory;
use InvalidArgumentException;
use React\EventLoop\Loop;
use React\EventLoop\LoopInterface;
use React\EventLoop\TimerInterface;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;
use React\Promise\Timer\TimeoutException;
use RuntimeException;
use Throwable;

use function React\Promise\resolve;
use function React\Promise\Timer\timeout;

/**
 * Route requests using dedicated Redis command and subscriber connections.
 *
 * @internal
 */
class RedisSubscriptionRelay implements SubscriptionRelay
{
    /** Seconds between liveness checks of the subscriber connection. */
    protected const PING_INTERVAL = 1.0;

    /** Seconds a liveness check may take, long enough to outlast a stalled event loop. */
    protected const PING_DEADLINE = 5.0;

    /** Bound each envelope before JSON decoding. */
    protected int $maxMessageBytes;

    protected int $baseMessageBytes;

    /** Loop shared by the two Redis clients and relay timers. */
    protected LoopInterface $loop;

    /** Connected subscriber or current subscription attempt. */
    protected ?Client $subscriber = null;

    /** Lazy Redis publisher. */
    protected ?Client $commands = null;

    /** Number of pending commands on the publisher. */
    protected int $publishing = 0;

    /** Local subscriber address. */
    protected ?string $node = null;

    /** Callback for incoming requests. */
    protected ?Closure $handler = null;

    /** Whether the subscriber has acknowledged the subscription. */
    protected bool $subscribed = false;

    /** Whether this relay has been closed. */
    protected bool $closed = false;

    /** Next subscriber liveness check. */
    protected ?TimerInterface $watchdog = null;

    /** Pending reconnect. */
    protected ?TimerInterface $retry = null;

    /** Current reconnect delay in seconds. */
    protected float $backoff = 0.1;

    /** @var array<string, array{string, Deferred, TimerInterface}> Outstanding requests indexed by correlation ID. */
    protected array $pending = [];

    /**
     * Configure the Redis connection and channel namespace.
     *
     * @param  string  $redisUrl  Redis connection URI.
     * @param  string  $prefix  Channel namespace.
     * @param  ?LoopInterface  $loop  Event loop.
     * @param  int  $maxTopicsPerConnection  Maximum topics used to size relay envelopes.
     */
    public function __construct(protected string $redisUrl, protected string $prefix = 'murmur:relay', ?LoopInterface $loop = null, int $maxTopicsPerConnection = 50, protected int $presenceMaxMemberBytes = 2048, int $maxWhisperBytes = 0)
    {
        if (preg_match('/\A[^\p{Z}\p{C}\s]+\z/u', $prefix) !== 1) {
            throw new InvalidArgumentException('The Redis subscription relay prefix must be nonempty and contain no whitespace or control characters.');
        }

        $this->baseMessageBytes = max(4096 + 4 * 1280 * $maxTopicsPerConnection, 1024 + 4 * (int) ceil($maxWhisperBytes / 3));
        $this->maxMessageBytes = $this->baseMessageBytes + 3 * (2 * $presenceMaxMemberBytes + 16) * $maxTopicsPerConnection;
        $this->loop = $loop ?? Loop::get();
    }

    /** Start subscribing to messages addressed to this endpoint. */
    public function listen(string $node, callable $handler): void
    {
        if ($this->closed || $this->node !== null || ! self::hex($node, 16)) {
            return;
        }

        $this->handler = Closure::fromCallable($handler);
        $this->start($node);
    }

    /** Start the subscriber after configuring the message handler. */
    protected function start(string $node): void
    {
        $this->node = $node;
        $this->subscribe();
    }

    /** Attempt a subscription and retry after disconnect or failure. */
    protected function subscribe(): void
    {
        try {
            $client = $this->subscriber = (new Factory($this->loop))->createLazyClient($this->redisUrl);
            $client->on('message', fn (string $channel, string $message) => $this->receive($message));
            $client->on('unsubscribe', $this->reconnect(...));
            timeout($client->subscribe($this->channel($this->node)), 5.0, $this->loop)->then(
                function () use ($client): void {
                    if ($this->subscriber === $client) {
                        $this->subscribed = true;
                        $this->backoff = 0.1;
                        $this->watchSubscriber($client);
                    }
                },
                fn () => $this->reconnect(),
            );
        } catch (Throwable) {
            $this->reconnect();
        }
    }

    /** Check the dedicated subscriber even when the channel is idle. */
    protected function watchSubscriber(Client $client): void
    {
        $this->watchdog = $this->loop->addTimer(static::PING_INTERVAL, function () use ($client): void {
            if ($this->subscriber !== $client || ! $this->healthy()) {
                return;
            }

            $this->watchdog = null;
            timeout($client->ping(), static::PING_DEADLINE, $this->loop)->then(
                function () use ($client): void {
                    if ($this->subscriber === $client && $this->healthy()) {
                        $this->watchSubscriber($client);
                    }
                },
                function () use ($client): void {
                    if ($this->subscriber === $client) {
                        $this->reconnect();
                    }
                },
            );
        });
    }

    /** Cancel the next liveness check. */
    protected function stopWatchdog(): void
    {
        if ($this->watchdog !== null) {
            $this->loop->cancelTimer($this->watchdog);
            $this->watchdog = null;
        }
    }

    /** Release the old subscriber and back off before resubscribing. */
    protected function reconnect(): void
    {
        if ($this->closed || $this->retry !== null) {
            return;
        }

        $this->subscribed = false;
        $this->stopWatchdog();
        $this->retry = $this->loop->addTimer($this->backoff, function (): void {
            $this->retry = null;
            $this->subscribe();
        });
        $this->backoff = min(5.0, $this->backoff * 2);
        $subscriber = $this->subscriber;
        $this->subscriber = null;
        $subscriber?->close();
    }

    /** Send a correlated request. */
    public function send(string $node, array $request, float $timeoutSeconds): PromiseInterface
    {
        if (! $this->healthy() || ! self::hex($node, 16) || ! is_finite($timeoutSeconds) || $timeoutSeconds <= 0 || count($this->pending) >= 1000) {
            return resolve(null);
        }

        try {
            $id = bin2hex(random_bytes(16));
            $deferred = new Deferred(fn () => $this->settle($id, null));
            $timer = $this->loop->addTimer($timeoutSeconds, function () use ($id): void {
                if (isset($this->pending[$id])) {
                    $this->settle($id, null);
                }
            });
            $this->pending[$id] = [$node, $deferred, $timer];

            $this->publish($node, 'request', $id, $request, $timeoutSeconds)->then(
                function ($receivers) use ($id): void {
                    if ($receivers === 0 && isset($this->pending[$id])) {
                        $this->settle($id, null);
                    }
                },
                fn () => $this->settle($id, null),
            );

            return $deferred->promise();
        } catch (Throwable) {
            if (isset($id)) {
                $this->settle($id, null);
            }

            return resolve(null);
        }
    }

    /** Encode and publish one bounded envelope. */
    protected function publish(string $node, string $type, string $id, array $payload, float $deadline): PromiseInterface
    {
        $message = json_encode(['type' => $type, 'id' => $id, 'from' => $this->node, 'payload' => $payload], JSON_THROW_ON_ERROR | JSON_PRESERVE_ZERO_FRACTION);
        if (strlen($message) > min($this->maxMessageBytes, $this->baseMessageBytes + $this->memberBytes($payload))) {
            throw new InvalidArgumentException('Subscription relay envelope exceeds its size limit.');
        }

        return $this->publishRaw($this->channel($node), $message, $deadline);
    }

    /** Publish through the bounded, non-blocking command connection. */
    protected function publishRaw(string $channel, string $message, float $deadline): PromiseInterface
    {
        if ($this->publishing >= 1000) {
            throw new RuntimeException('Subscription relay publisher is at capacity.');
        }

        $client = $this->commands ??= (new Factory($this->loop))->createLazyClient($this->redisUrl);

        $operation = $client->publish($channel, $message);
        $this->publishing++;

        return timeout($operation, $deadline, $this->loop)
            ->catch(function (TimeoutException $error) use ($client): never {
                if ($this->commands === $client) {
                    $this->commands = null;
                    $client->close();
                }

                throw $error;
            })->finally(function (): void {
                $this->publishing--;
            });
    }

    /** Dispatch a validated envelope, containing all failures within the callback. */
    protected function receive(string $message): void
    {
        if ($this->closed) {
            return;
        }

        try {
            $data = strlen($message) <= $this->maxMessageBytes ? json_decode($message, true, 16) : null;
            $type = $data['type'] ?? null;
            $id = $data['id'] ?? null;
            $from = $data['from'] ?? null;
            $payload = $data['payload'] ?? null;
            if (! in_array($type, ['request', 'reply'], true) || ! self::hex($id, 32)
                || ! self::hex($from, 16) || ! is_array($payload)
                || strlen($message) > $this->baseMessageBytes + $this->memberBytes($payload)) {
                throw new InvalidArgumentException('Malformed subscription relay envelope.');
            }

            if ($type === 'reply') {
                if (($this->pending[$id][0] ?? null) === $from) {
                    $this->settle($id, $payload);
                }

                return;
            }

            $reply = ($this->handler)($payload);
            $this->publish($from, 'reply', $id, $reply, 5.0)->catch(static function (): void {});
        } catch (Throwable $error) {
            ErrorReporter::report($error);
        }
    }

    /** Increase the legacy envelope budget only for actual member claims. */
    private function memberBytes(array $payload): int
    {
        $bytes = 0;
        foreach (is_array($payload['grants'] ?? null) ? $payload['grants'] : [] as $grant) {
            $member = is_array($grant) ? ($grant['member'] ?? null) : null;
            if (is_string($member) && strlen($member) <= $this->presenceMaxMemberBytes) {
                $bytes += strlen(json_encode($member, JSON_THROW_ON_ERROR)) + strlen(',"member":');
            }
        }

        return $bytes;
    }

    /** Clear the timer and resolve a request once. */
    protected function settle(string $id, ?array $reply): void
    {
        if (! isset($this->pending[$id])) {
            return;
        }

        [, $deferred, $timer] = $this->pending[$id];
        unset($this->pending[$id]);
        $this->loop->cancelTimer($timer);
        $deferred->resolve($reply);
    }

    /** Form the Redis channel for a validated node address. */
    protected function channel(string $node): string
    {
        return $this->prefix.':'.$node;
    }

    /** Check a fixed-width hexadecimal address or correlation ID. */
    protected static function hex(mixed $value, int $length): bool
    {
        return is_string($value) && strlen($value) === $length && preg_match('/\A[0-9a-f]+\z/', $value) === 1;
    }

    /** Report whether replies can reach this subscriber. */
    public function healthy(): bool
    {
        return $this->subscribed && ! $this->closed;
    }

    /** Disconnect clients and settle outstanding requests. */
    public function close(): void
    {
        if ($this->closed) {
            return;
        }

        $this->closed = true;
        $this->stopWatchdog();
        if ($this->retry !== null) {
            $this->loop->cancelTimer($this->retry);
            $this->retry = null;
        }

        foreach (array_keys($this->pending) as $id) {
            $this->settle($id, null);
        }

        $this->subscriber?->close();
        $this->commands?->close();
        $this->subscriber = $this->commands = null;
        $this->handler = null;
    }
}
