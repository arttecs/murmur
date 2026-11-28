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
    /** Bound each envelope before JSON decoding. */
    private const MAX_MESSAGE_BYTES = 4_194_304;

    /** Loop shared by the two Redis clients and relay timers. */
    private LoopInterface $loop;

    /** Connected subscriber or current subscription attempt. */
    private ?Client $subscriber = null;

    /** Lazy Redis publisher. */
    private ?Client $commands = null;

    /** Number of pending commands on the publisher. */
    private int $publishing = 0;

    /** Local subscriber address. */
    private ?string $node = null;

    /** Callback for incoming requests. */
    private ?Closure $handler = null;

    /** Whether the subscriber has acknowledged the subscription. */
    private bool $subscribed = false;

    /** Whether this relay has been closed. */
    private bool $closed = false;

    /** Pending reconnect. */
    private ?TimerInterface $retry = null;

    /** Current reconnect delay in seconds. */
    private float $backoff = 0.1;

    /** Outstanding requests indexed by correlation ID. */
    private array $pending = [];

    /**
     * Configure the Redis connection and channel namespace.
     *
     * @param  string  $redisUrl  Redis connection URI.
     * @param  string  $prefix  Channel namespace.
     * @param  ?LoopInterface  $loop  Event loop.
     */
    public function __construct(private string $redisUrl, private string $prefix = 'murmur:relay', ?LoopInterface $loop = null)
    {
        $this->loop = $loop ?? Loop::get();
    }

    /** Start subscribing to messages addressed to this endpoint. */
    public function listen(string $node, callable $handler): void
    {
        if ($this->closed || $this->node !== null || ! self::hex($node, 16)) {
            return;
        }

        $this->node = $node;
        $this->handler = Closure::fromCallable($handler);
        $this->subscribe();
    }

    /** Attempt a subscription and retry after disconnect or failure. */
    private function subscribe(): void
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
                    }
                },
                fn () => $this->reconnect(),
            );
        } catch (Throwable) {
            $this->reconnect();
        }
    }

    /** Release the old subscriber and back off before resubscribing. */
    private function reconnect(): void
    {
        if ($this->closed || $this->retry !== null) {
            return;
        }

        $this->subscribed = false;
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
        return $this->sendObserved($node, $request, $timeoutSeconds, static function (): void {});
    }

    /** Report a known missing listener or elapsed deadline to the server. */
    public function sendObserved(string $node, array $request, float $timeoutSeconds, Closure $observe): PromiseInterface
    {
        if (! $this->healthy() || ! self::hex($node, 16) || ! is_finite($timeoutSeconds) || $timeoutSeconds <= 0 || count($this->pending) >= 1000) {
            return resolve(null);
        }

        try {
            $id = bin2hex(random_bytes(16));
            $deferred = new Deferred(fn () => $this->settle($id, null));
            $timer = $this->loop->addTimer($timeoutSeconds, function () use ($id, $observe): void {
                if (isset($this->pending[$id])) {
                    $this->observe($observe, 'timeout');
                    $this->settle($id, null);
                }
            });
            $this->pending[$id] = [$node, $deferred, $timer];

            $this->publish($node, 'request', $id, $request, $timeoutSeconds)->then(
                function ($receivers) use ($id, $observe): void {
                    if ($receivers === 0 && isset($this->pending[$id])) {
                        $this->observe($observe, 'unreachable');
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

    /** Account for a transport outcome without disrupting request settlement. */
    private function observe(Closure $observe, string $outcome): void
    {
        try {
            $observe($outcome);
        } catch (Throwable $error) {
            ErrorReporter::report($error);
        }
    }

    /** Encode and publish one bounded envelope. */
    private function publish(string $node, string $type, string $id, array $payload, float $deadline): PromiseInterface
    {
        if ($this->publishing >= 1000) {
            throw new RuntimeException('Subscription relay publisher is at capacity.');
        }

        $message = json_encode(['type' => $type, 'id' => $id, 'from' => $this->node, 'payload' => $payload], JSON_THROW_ON_ERROR);
        if (strlen($message) > self::MAX_MESSAGE_BYTES) {
            throw new InvalidArgumentException('Subscription relay envelope exceeds its size limit.');
        }

        $client = $this->commands ??= (new Factory($this->loop))->createLazyClient($this->redisUrl);

        $operation = $client->publish($this->channel($node), $message);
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
    private function receive(string $message): void
    {
        if ($this->closed) {
            return;
        }

        try {
            $data = strlen($message) <= self::MAX_MESSAGE_BYTES ? json_decode($message, true, 16) : null;
            $type = $data['type'] ?? null;
            $id = $data['id'] ?? null;
            $from = $data['from'] ?? null;
            $payload = $data['payload'] ?? null;
            if (! in_array($type, ['request', 'reply'], true) || ! self::hex($id, 32)
                || ! self::hex($from, 16) || ! is_array($payload)) {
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

    /** Clear the timer and resolve a request once. */
    private function settle(string $id, ?array $reply): void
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
    private function channel(string $node): string
    {
        return $this->prefix.':'.$node;
    }

    /** Check a fixed-width hexadecimal address or correlation ID. */
    private static function hex(mixed $value, int $length): bool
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
