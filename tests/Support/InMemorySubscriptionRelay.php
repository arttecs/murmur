<?php

namespace Arttecs\Murmur\Tests\Support;

use Arttecs\Murmur\Contracts\SubscriptionRelay;
use Closure;
use React\Promise\PromiseInterface;

use function React\Promise\resolve;

/**
 * Record outgoing requests and resolve them through a configurable callback.
 *
 * @internal
 */
class InMemorySubscriptionRelay implements SubscriptionRelay
{
    /** @var list<array{string, array}> Recorded outgoing requests. */
    public array $sent = [];

    /** Address registered by the server. */
    public ?string $node = null;

    /** The current node's synchronous request handler. */
    public ?Closure $handler = null;

    /** @param  ?Closure  $reply  Callback supplying an outgoing request's reply. */
    public function __construct(protected ?Closure $reply = null) {}

    /** Capture the listener for incoming requests. */
    public function listen(string $node, callable $handler): void
    {
        $this->node = $node;
        $this->handler = Closure::fromCallable($handler);
    }

    /** Record an outbound request and return its configured reply. */
    public function send(string $node, array $request, float $timeoutSeconds): PromiseInterface
    {
        $this->sent[] = [$node, $request];

        return resolve(($this->reply ?? fn () => null)($node, $request, $timeoutSeconds));
    }

    /** Report whether the listener is registered. */
    public function healthy(): bool
    {
        return $this->handler !== null;
    }

    /** Remove the listener. */
    public function close(): void
    {
        $this->handler = null;
    }
}
