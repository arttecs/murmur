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
    /** Track outgoing subscription changes. */
    protected PendingRequests $requests;

    /** The currently registered node. */
    protected ?string $node = null;

    /** The synchronous listener for the current node. */
    protected ?Closure $handler = null;

    /** Whether the relay has closed. */
    protected bool $closed = false;

    /** Create a relay sharing the worker channel. */
    public function __construct(protected Channel $channel, LoopInterface $loop)
    {
        $this->requests = new PendingRequests($loop, $channel);
        $channel->onClose($this->close(...));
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
        if ($this->closed || ! WorkerProtocol::node($node)) {
            return resolve(null);
        }

        return $this->requests->send(
            ['type' => 'relay_send', 'node' => $node, 'body' => $request],
            $timeoutSeconds,
            static fn (array $message): bool => ($message['node'] ?? null) === $node,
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

            return;
        }

        if ($type !== 'relay_call' || $this->handler === null || ($message['node'] ?? null) !== $this->node
            || ! WorkerProtocol::token($message['origin'] ?? null) || ! is_array($message['body'])) {
            return;
        }

        try {
            $reply = ($this->handler)($message['body']);
            if (is_array($reply)) {
                $this->channel->send([
                    'type' => 'relay_reply',
                    'request' => $message['request'],
                    'origin' => $message['origin'],
                    'node' => $this->node,
                    'body' => $reply,
                ]);
            }
        } catch (Throwable) {
        }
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
        if ($this->node !== null && $this->channel->writable()) {
            $this->channel->send(['type' => 'unregister']);
        }
        $this->handler = null;
        $this->requests->close();
    }
}
