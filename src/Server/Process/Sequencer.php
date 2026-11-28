<?php

namespace Arttecs\Murmur\Server\Process;

use Arttecs\Murmur\Server\Log\MemoryEventLog;
use Closure;
use Generator;
use JsonException;

/**
 * Own event sequencing and route traffic among inherited worker channels.
 *
 * @internal
 */
class Sequencer
{
    /** Default live queue budget per worker. */
    protected const PENDING_BYTES = 8_388_608;

    /** Output streams keyed by unique worker incarnation. */
    protected array $outputs = [];

    /** Address registered by each worker incarnation. */
    protected array $nodes = [];

    /** Set the authoritative log and framing limits. */
    public function __construct(
        protected MemoryEventLog $log,
        protected int $maxTopics,
        protected int $frameLimit,
        protected ?int $pendingBytes = null,
    ) {}

    /** Get the maximum accepted line length. */
    public function frameLimit(): int
    {
        return $this->frameLimit;
    }

    /** Capture the history and register the live destination in the same loop callback. */
    public function attach(Channel $channel, Closure $kill): string
    {
        $worker = bin2hex(random_bytes(16));
        [$floor, $events] = $this->log->snapshot();
        $this->outputs[$worker] = new WorkerOutput(
            $channel,
            $this->snapshot((string) $floor, $events),
            $this->pendingBytes ?? max(self::PENDING_BYTES, 2 * $this->frameLimit),
            $kill,
        );

        return $worker;
    }

    /** Release the output and relay address belonging to a departed worker. */
    public function detach(string $worker): void
    {
        unset($this->outputs[$worker], $this->nodes[$worker]);
    }

    /** Encode the snapshot one frame at a time as the pipe can accept it. */
    protected function snapshot(string $floor, Generator $events): Generator
    {
        yield Channel::encode(['type' => 'snapshot', 'floor' => $floor]);
        foreach ($events as $event) {
            yield WorkerProtocol::eventFrame($event);
        }
    }

    /** Handle validated worker traffic and ignore malformed messages. */
    public function receive(string $worker, array $message): void
    {
        $type = $message['type'] ?? null;
        $node = $message['node'] ?? null;
        $request = $message['request'] ?? null;

        if ($type === 'register' && WorkerProtocol::node($node)) {
            $this->nodes[$worker] = $node;
        } elseif ($type === 'unregister') {
            unset($this->nodes[$worker]);
        } elseif ($type === 'publish' && WorkerProtocol::token($request)) {
            $events = WorkerProtocol::events($message, false, $this->maxTopics);
            if ($events !== null) {
                $this->publish($worker, $request, $events);
            }
        } elseif ($type === 'relay_send' && WorkerProtocol::token($request) && WorkerProtocol::node($node)
            && is_array($message['body'] ?? null)) {
            $target = array_search($node, $this->nodes, true);
            if ($target === false) {
                $this->send($worker, ['type' => 'relay_result', 'request' => $request, 'node' => $node, 'body' => null]);
            } else {
                $this->send($target, ['type' => 'relay_call', 'request' => $request, 'origin' => $worker, 'node' => $node, 'body' => $message['body']]);
            }
        } elseif ($type === 'relay_reply' && WorkerProtocol::token($request) && WorkerProtocol::token($message['origin'] ?? null)
            && WorkerProtocol::node($node) && $node === ($this->nodes[$worker] ?? null) && is_array($message['body'] ?? null)) {
            $this->send($message['origin'], ['type' => 'relay_result', 'request' => $request, 'node' => $node, 'body' => $message['body']]);
        }
    }

    /** Append and broadcast the validated batch before acknowledging its origin. */
    protected function publish(string $worker, string $request, array $events): void
    {
        $ids = [];
        $assigned = array_map($this->log->append(...), $events);
        foreach ($assigned as $event) {
            $ids[] = (string) $event->id;
            $frame = WorkerProtocol::eventFrame($event);
            foreach ($this->outputs as $output) {
                $output->send($frame);
            }
        }

        $this->send($worker, ['type' => 'published', 'request' => $request, 'ids' => $ids]);
    }

    /** Send a control frame to a single connected worker. */
    protected function send(string $worker, array $message): void
    {
        try {
            $frame = Channel::encode($message);
            if (strlen($frame) - 1 <= $this->frameLimit) {
                ($this->outputs[$worker] ?? null)?->send($frame);
            }
        } catch (JsonException) {
        }
    }
}
