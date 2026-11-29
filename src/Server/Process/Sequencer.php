<?php

namespace Arttecs\Murmur\Server\Process;

use Closure;

/**
 * Sequence event batches and route controls among worker incarnations.
 *
 * @internal
 */
class Sequencer
{
    /** Supervisor monitor cadence in seconds. */
    public const MONITOR_INTERVAL = 0.1;

    /** Maximum interval before a monitor tick is considered late. */
    protected const MONITOR_LATE_NS = 200_000_000;

    /** Maximum time a backpressured worker may go without a drain. */
    protected const STALL_SECONDS = 30.0;

    /** Output streams keyed by worker incarnation. */
    protected array $outputs = [];

    /** Registered relay addresses keyed by worker incarnation. */
    protected array $nodes = [];

    /** Active relay routes keyed by origin and request. */
    protected array $routes = [];

    /** Monotonic time of the previous supervisor monitor tick. */
    protected int $lastCheck;

    /** Last assigned incarnation number. */
    protected int $incarnation = 0;

    /** Configure the batch log and worker channel. */
    public function __construct(
        protected BatchLog $log,
        protected int $maxTopics,
        protected int $frameLimit,
        protected float $stallSeconds = self::STALL_SECONDS,
    ) {
        $this->lastCheck = hrtime(true);
    }

    /** Get the maximum accepted frame length. */
    public function frameLimit(): int
    {
        return $this->frameLimit;
    }

    /** Start a worker at the oldest retained batch. */
    public function attach(Channel $channel, Closure $kill): string
    {
        $worker = sprintf('%032x', ++$this->incarnation);
        $this->outputs[$worker] = new WorkerOutput($channel, $this->log, $kill);
        $channel->onClose(fn () => $this->detach($worker));

        return $worker;
    }

    /** Resolve calls to a departed worker and release its routes. */
    public function detach(string $worker): void
    {
        unset($this->outputs[$worker], $this->nodes[$worker], $this->routes[$worker]);
        foreach ($this->routes as $origin => $requests) {
            foreach ($requests as $request => [$target, $node]) {
                if ($target === $worker) {
                    $this->result($origin, $request, $node, null);
                }
            }
        }
    }

    /** Replace stalled workers and discard expired relay routes. */
    public function checkProgress(): void
    {
        $now = hrtime(true);
        $gap = $now - $this->lastCheck;
        $late = $gap >= self::MONITOR_LATE_NS;
        $this->lastCheck = $now;
        foreach ($this->outputs as $output) {
            if ($late) {
                $output->rearmProgress($now, $gap - (int) (self::MONITOR_INTERVAL * 1e9));
            }
            $output->checkProgress($now, $this->stallSeconds);
        }
        foreach ($this->routes as $origin => $requests) {
            foreach ($requests as $request => [, , $deadline]) {
                if ($deadline <= $now) {
                    unset($this->routes[$origin][$request]);
                }
            }
        }
    }

    /** Handle validated worker traffic and ignore malformed messages. */
    public function receive(string $worker, array $message): void
    {
        $type = $message['type'] ?? null;
        $node = $message['node'] ?? null;
        $request = $message['request'] ?? null;
        $output = $this->outputs[$worker] ?? null;
        if ($output === null) {
            return;
        }

        if ($type === 'register' && WorkerProtocol::node($node)) {
            $this->nodes[$worker] = $node;
        } elseif ($type === 'unregister') {
            unset($this->nodes[$worker]);
        } elseif ($type === 'ready') {
            $output->ready();
        } elseif (! WorkerProtocol::token($request)) {
            return;
        } elseif ($type === 'publish') {
            $ids = $output->canPublish() && is_int($message['deadline'] ?? null)
                && WorkerProtocol::validBatch($message, $this->maxTopics) && hrtime(true) < $message['deadline']
                ? $this->log->append($message, $this->frameLimit)
                : null;
            if ($ids === null) {
                $output->reject($request);

                return;
            }

            $output->mark($this->log->head(), ['type' => 'published', 'request' => $request, 'ids' => $ids], true);
            foreach ($this->outputs as $destination) {
                $destination->pump();
            }
        } elseif ($type === 'barrier') {
            $output->mark($this->log->head(), ['type' => 'barrier_done', 'request' => $request]);
        } elseif ($type === 'relay_send' && WorkerProtocol::node($node) && is_array($message['body'] ?? null)
            && is_int($message['deadline'] ?? null) && $message['deadline'] > hrtime(true)) {
            $target = array_search($node, $this->nodes, true);
            if ($target !== false) {
                $this->routes[$worker][$request] = [$target, $node, $message['deadline']];
            }
            if ($target === false || ! ($this->outputs[$target] ?? null)?->relay([
                'type' => 'relay_call', 'request' => $request, 'origin' => $worker, 'node' => $node, 'body' => $message['body'],
            ])) {
                $this->result($worker, $request, $node, null, busy: $target !== false);
            }
        } elseif ($type === 'relay_reply' && WorkerProtocol::token($message['origin'] ?? null)) {
            $origin = $message['origin'];
            $route = $this->routes[$origin][$request] ?? null;
            if ($route !== null && $route[0] === $worker) {
                $this->result($origin, $request, $route[1], is_array($message['body'] ?? null) ? $message['body'] : null, busy: ! is_array($message['body'] ?? null));
            }
        }
    }

    /** Complete one routed call, using a compact failure if its result cannot fit. */
    protected function result(string $origin, string $request, string $node, ?array $body, bool $busy = false): void
    {
        unset($this->routes[$origin][$request]);
        $output = $this->outputs[$origin] ?? null;
        $message = ['type' => 'relay_result', 'request' => $request, 'node' => $node, 'body' => $body];
        if ($output !== null && ($body === null || ! $output->relay($message))) {
            $message['body'] = null;
            $message['busy'] = $busy || $body !== null;
            $output->relay($message, true);
        }
    }
}
