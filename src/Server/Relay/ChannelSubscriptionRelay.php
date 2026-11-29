<?php

namespace Arttecs\Murmur\Server\Relay;

use Arttecs\Murmur\Contracts\SubscriptionRelay;
use Arttecs\Murmur\Server\Process\Channel;
use Arttecs\Murmur\Server\Process\PendingRequests;
use Arttecs\Murmur\Server\Process\WorkerProtocol;
use Closure;
use React\EventLoop\LoopInterface;
use React\Promise\PromiseInterface;
use Throwable;

use function React\Promise\resolve;

/**
 * Relay subscription changes through the supervisor's inherited pipes.
 *
 * @internal
 */
class ChannelSubscriptionRelay implements SubscriptionRelay
{
    /** A forwarded whisper could not enter the worker relay path. */
    public const WHISPER_UNAVAILABLE = ['whisper_unavailable' => true];

    /** Maximum outstanding relay requests per incarnation. */
    protected const MAX_PENDING = 1000;

    /** Maximum outstanding forwarded whispers per incarnation. */
    protected const MAX_WHISPER_PENDING = 32;

    /** Track outgoing forwarded whispers independently. */
    protected PendingRequests $whispers;

    /** Track outgoing subscription changes. */
    protected PendingRequests $requests;

    /** The currently registered node. */
    protected ?string $node = null;

    /** The listener for the current node. */
    protected ?Closure $handler = null;

    /** Whether the relay has closed. */
    protected bool $closed = false;

    /** Whether unregistration is waiting for pipe space. */
    protected bool $unregisterPending = false;

    /** Create a relay sharing the worker channel. */
    public function __construct(protected Channel $channel, LoopInterface $loop)
    {
        $this->requests = new PendingRequests($loop, $channel);
        $this->whispers = new PendingRequests($loop, $channel);
        $channel->onClose($this->close(...));
        $channel->onDrain($this->flushUnregister(...));
    }

    /** Register the local listener with the supervisor. */
    public function listen(string $node, callable $handler): void
    {
        if (! $this->closed && WorkerProtocol::node($node) && $this->channel->writable()) {
            $this->node = $node;
            $this->handler = Closure::fromCallable($handler);
            $this->channel->send(['type' => 'register', 'node' => $node]);
        }
    }

    /** Deliver a change to the specified node by the given deadline. */
    public function send(string $node, array $request, float $timeoutSeconds): PromiseInterface
    {
        $whisper = ($request['type'] ?? null) === 'whisper';
        $unsent = $whisper ? self::WHISPER_UNAVAILABLE : null;
        if ($this->closed || ! WorkerProtocol::node($node) || ! is_finite($timeoutSeconds) || $timeoutSeconds <= 0) {
            return resolve($unsent);
        }

        return ($whisper ? $this->whispers : $this->requests)->send(
            ['type' => 'relay_send', 'node' => $node, 'body' => $request,
                'deadline' => hrtime(true) + (int) min(PHP_INT_MAX / 2, $timeoutSeconds * 1e9)],
            $timeoutSeconds,
            static fn (array $message): bool => ($message['node'] ?? null) === $node && ($whisper || ($message['busy'] ?? false) !== true),
            lost: $unsent,
            maxPending: $whisper ? self::MAX_WHISPER_PENDING : self::MAX_PENDING,
            waitForDrain: ! $whisper,
            unsent: $unsent,
        );
    }

    /** Dispatch a routed request or accept a correlated reply. */
    public function receive(array $message): void
    {
        $type = $message['type'] ?? null;
        if ($this->closed || ! WorkerProtocol::token($message['request'] ?? null) || ! array_key_exists('body', $message)) {
            return;
        }

        if ($type === 'relay_result' && ($message['body'] === null || is_array($message['body']))) {
            $this->requests->receive($message, $message['body']);
            $this->whispers->receive($message, ($message['busy'] ?? false) === true ? self::WHISPER_UNAVAILABLE : $message['body']);

            return;
        }

        if ($type !== 'relay_call' || $this->handler === null || ($message['node'] ?? null) !== $this->node
            || ! WorkerProtocol::token($message['origin'] ?? null) || ! is_array($message['body'])) {
            return;
        }

        $response = [
            'type' => 'relay_reply',
            'request' => $message['request'],
            'origin' => $message['origin'],
            'node' => $this->node,
        ];
        try {
            $reply = ($this->handler)($message['body']);
        } catch (Throwable) {
            return;
        }

        if ($reply instanceof PromiseInterface) {
            $reply->then(fn (array $body) => $this->reply($response, $body))->catch(static fn () => null);

            return;
        }

        $this->reply($response, $reply);
    }

    /** Send the response or fall back to a compact transport failure. */
    protected function reply(array $response, mixed $reply): void
    {
        try {
            if (! is_array($reply) || $this->channel->send($response + ['body' => $reply])) {
                return;
            }
        } catch (Throwable) {
        }

        $this->channel->send($response + ['body' => null]);
    }

    /** Report whether this node can handle incoming changes. */
    public function healthy(): bool
    {
        return ! $this->closed && $this->handler !== null && $this->channel->writable();
    }

    /** Release the node and settle outstanding sends. */
    public function close(): void
    {
        if ($this->closed) {
            return;
        }

        $this->closed = true;
        $this->handler = null;
        $this->requests->close();
        $this->whispers->close();
        $this->unregisterPending = $this->node !== null;
        $this->flushUnregister();
    }

    /** Retry the queued unregistration when space becomes available. */
    protected function flushUnregister(): void
    {
        if ($this->unregisterPending) {
            $this->unregisterPending = $this->channel->writable() && ! $this->channel->send(['type' => 'unregister']);
        }
    }
}
