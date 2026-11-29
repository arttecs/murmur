<?php

namespace Arttecs\Murmur\Server\Relay;

use Arttecs\Murmur\Contracts\SubscriptionRelay;
use Arttecs\Murmur\Server\ErrorReporter;
use Arttecs\Murmur\Server\RateLimiter;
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

    private int $whisperMessageBytes;

    private ?self $whisperRelay = null;

    private int $pendingWhispers = 0;

    public const WHISPER_UNAVAILABLE = ['whisper_transport_unavailable' => true];

    private bool $whisperChannel = false;

    private ?Closure $receiveWhisper = null;

    private ?RateLimiter $whisperIngress = null;

    private ?Closure $dropWhisper = null;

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

    /** @var array<string, array{string, Deferred, TimerInterface, bool}> Outstanding requests indexed by correlation ID. */
    protected array $pending = [];

    /**
     * Configure the Redis connection and channel namespace.
     *
     * @param  string  $redisUrl  Redis connection URI.
     * @param  string  $prefix  Channel namespace.
     * @param  ?LoopInterface  $loop  Event loop.
     * @param  int  $maxTopicsPerConnection  Maximum topics used to size relay envelopes.
     */
    public function __construct(protected string $redisUrl, protected string $prefix = 'murmur:relay', ?LoopInterface $loop = null, int $maxTopicsPerConnection = 50, protected int $presenceMaxMemberBytes = 2048, private int $maxWhisperBytes = 4096)
    {
        if (preg_match('/\A[^\p{Z}\p{C}\s]+\z/u', $prefix) !== 1) {
            throw new InvalidArgumentException('The Redis subscription relay prefix must be nonempty and contain no whitespace or control characters.');
        }

        $this->baseMessageBytes = 4096 + 4 * 1280 * $maxTopicsPerConnection;
        $empty = ['type' => 'whisper', 'handle' => str_repeat('a', 32), 'body' => '', 'from' => str_repeat('a', 16),
            'to' => str_repeat('a', 16), 'nonce' => str_repeat('a', 32), 'mac' => str_repeat('a', 64)];
        $this->whisperMessageBytes = strlen(self::encode('request', str_repeat('a', 32), str_repeat('a', 16), $empty))
            + 4 * (int) ceil($maxWhisperBytes / 3);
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

    /** Start the independent Redis subscriber and writer for forwarded whispers. */
    public function listenForWhispers(string $node, int $rate, Closure $onDrop): void
    {
        if ($this->closed || $this->whisperRelay !== null || ! self::hex($node, 16)) {
            return;
        }

        $lane = $this->whisperRelay = new self($this->redisUrl, $this->prefix, $this->loop);
        $lane->whisperChannel = true;
        $lane->receiveWhisper = fn (string $message) => $this->receiveMessage($message, true);
        $this->whisperIngress = new RateLimiter($rate);
        $this->dropWhisper = $onDrop;
        $lane->start($node);
    }

    /** Report whether the independent whisper subscriber can receive replies. */
    public function whisperHealthy(): bool
    {
        return $this->whisperRelay?->healthy() ?? false;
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
            $client->on('message', $this->receiveWhisper === null
                ? fn (string $channel, string $message) => $this->receive($message)
                : fn (string $channel, string $message) => ($this->receiveWhisper)($message));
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

    /** Check the local wire limit before submitting an already signed whisper. */
    public function fitsWhisperRequest(array $request, int $bodyBytes): bool
    {
        return $bodyBytes <= $this->maxWhisperBytes
            && strlen(self::encode('request', str_repeat('a', 32), $this->node, $request)) <= $this->whisperMessageBytes;
    }

    /** Send a correlated request. */
    public function send(string $node, array $request, float $timeoutSeconds): PromiseInterface
    {
        $whisper = ($request['type'] ?? null) === 'whisper';
        $pending = $whisper ? $this->pendingWhispers : count($this->pending) - $this->pendingWhispers;
        if ($whisper && ! $this->whisperHealthy()) {
            return resolve(self::WHISPER_UNAVAILABLE);
        }
        if ((! $whisper && ! $this->healthy()) || ! self::hex($node, 16) || ! is_finite($timeoutSeconds) || $timeoutSeconds <= 0 || $pending >= 1000) {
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
            $this->pending[$id] = [$node, $deferred, $timer, $whisper];
            $this->pendingWhispers += (int) $whisper;

            $this->publish($node, 'request', $id, $request, $timeoutSeconds, $whisper)->then(
                function ($receivers) use ($id, $whisper): void {
                    if ($receivers === 0 && isset($this->pending[$id])) {
                        $this->settle($id, $whisper ? self::WHISPER_UNAVAILABLE : null);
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
    protected function publish(string $node, string $type, string $id, array $payload, float $deadline, bool $whisper = false): PromiseInterface
    {
        $message = self::encode($type, $id, $this->node, $payload);
        $limit = $whisper && $type === 'request'
            ? $this->whisperMessageBytes
            : min($this->maxMessageBytes, $this->baseMessageBytes + $this->memberBytes($payload));
        if (strlen($message) > $limit) {
            throw new InvalidArgumentException('Subscription relay envelope exceeds its size limit.');
        }

        $publisher = $whisper ? $this->whisperRelay : $this;

        return $publisher->publishRaw($publisher->channel($node), $message, $deadline);
    }

    /** Encode the transport wrapper using the same rules for sizing and sending. */
    private static function encode(string $type, string $id, ?string $from, array $payload): string
    {
        return json_encode(compact('type', 'id', 'from', 'payload'), JSON_THROW_ON_ERROR | JSON_PRESERVE_ZERO_FRACTION);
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
        $this->receiveMessage($message, false);
    }

    /** Validate that the transport message belongs to the receiving channel. */
    private function receiveMessage(string $message, bool $whisperLane): void
    {
        if ($this->closed) {
            return;
        }

        try {
            $data = strlen($message) <= ($whisperLane ? max($this->baseMessageBytes, $this->whisperMessageBytes) : $this->maxMessageBytes) ? json_decode($message, true, 16) : null;
            $type = $data['type'] ?? null;
            $id = $data['id'] ?? null;
            $from = $data['from'] ?? null;
            $payload = $data['payload'] ?? null;
            $whisper = $type === 'request' && ($payload['type'] ?? null) === 'whisper';
            if (! in_array($type, ['request', 'reply'], true) || ! self::hex($id, 32)
                || ! self::hex($from, 16) || ! is_array($payload)
                || strlen($message) > ($whisper ? max($this->whisperMessageBytes, $this->baseMessageBytes)
                    : min($this->maxMessageBytes, $this->baseMessageBytes + $this->memberBytes($payload)))) {
                throw new InvalidArgumentException('Malformed subscription relay envelope.');
            }

            if ($type === 'reply') {
                if (($this->pending[$id][0] ?? null) === $from && $this->pending[$id][3] === $whisperLane
                    && $payload !== self::WHISPER_UNAVAILABLE) {
                    $this->settle($id, $payload);
                }

                return;
            }

            if ($whisper !== $whisperLane) {
                return;
            }
            if ($whisperLane) {
                if (($payload['from'] ?? null) !== $from) {
                    return;
                }
                if ($this->whisperIngress->attempt($from, hrtime(true) / 1e9) !== null) {
                    ($this->dropWhisper)();

                    return;
                }
            }

            $reply = ($this->handler)($payload);
            $this->publish($from, 'reply', $id, $reply, 5.0, $whisper)->catch(static function (): void {});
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

        [, $deferred, $timer, $whisper] = $this->pending[$id];
        $this->pendingWhispers -= (int) $whisper;
        unset($this->pending[$id]);
        $this->loop->cancelTimer($timer);
        $deferred->resolve($reply);
    }

    /** Form the Redis channel for a validated node address. */
    protected function channel(string $node): string
    {
        return $this->prefix.':'.$node.($this->whisperChannel ? ':whisper' : '');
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
        $this->whisperRelay?->close();
        $this->whisperRelay = null;
        $this->subscriber = $this->commands = null;
        $this->handler = $this->receiveWhisper = null;
    }
}
