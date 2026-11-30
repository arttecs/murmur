<?php

namespace Arttecs\Murmur\Server\Process;

use Arttecs\Murmur\Server\Auth\Member;
use Arttecs\Murmur\Server\ErrorReporter;
use Arttecs\Murmur\Server\Topic;
use Closure;
use InvalidArgumentException;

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

    /** Divide retained history between releases and concurrent worker traffic. */
    protected const RELEASE_HEADROOM = 2;

    /** Frames written to workers for membership releases per monitor tick. */
    protected const RELEASE_WRITES = 20_000;

    /** Central membership store when presence is enabled. */
    protected ?SequencedPresence $presence;

    /** Configure the batch log and worker channel. */
    public function __construct(
        protected BatchLog $log,
        protected int $maxTopics,
        protected int $frameLimit,
        protected float $stallSeconds = self::STALL_SECONDS,
        int $maxMembers = 0,
        protected int $memberBytes = Member::DEFAULT_MAX_BYTES,
        protected int $whisperBytes = 0,
        protected ?int $inboundFrameLimit = null,
    ) {
        $this->lastCheck = hrtime(true);
        $this->presence = $maxMembers > 0 ? new SequencedPresence($log, $maxMembers, $memberBytes) : null;
    }

    /** Get the maximum frame sent to a worker. */
    public function frameLimit(): int
    {
        return $this->frameLimit;
    }

    /** Get the maximum frame accepted from a worker. */
    public function inboundFrameLimit(): int
    {
        return $this->inboundFrameLimit ?? $this->frameLimit;
    }

    /** Start a worker at the oldest retained batch. */
    public function attach(Channel $channel, Closure $kill): string
    {
        $worker = sprintf('%032x', ++$this->incarnation);
        $this->outputs[$worker] = new WorkerOutput($channel, $this->log, $kill, $this->frameLimit);
        $channel->onClose(fn () => $this->detach($worker));

        return $worker;
    }

    /** Resolve calls to a departed worker and release its routes. */
    public function detach(string $worker): void
    {
        unset($this->outputs[$worker], $this->nodes[$worker], $this->routes[$worker]);
        $this->presence?->clear($worker);
        foreach ($this->routes as $origin => $requests) {
            foreach ($requests as $request => [$target, $node, $deadline, $whisper]) {
                if ($target === $worker) {
                    $this->result($origin, $request, $node, null, busy: $whisper && $deadline <= hrtime(true));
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
        $this->presence?->release($this->releaseBudget());
        $this->pump();
        foreach ($this->routes as $origin => $requests) {
            foreach ($requests as $request => [, $node, $deadline, $whisper]) {
                if ($deadline <= $now) {
                    if ($whisper) {
                        $this->result($origin, $request, $node, null, busy: true);
                    } else {
                        unset($this->routes[$origin][$request]);
                    }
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
            if (in_array($type, ['presence_join', 'presence_leave', 'whisper_send'], true)) {
                ErrorReporter::report(new InvalidArgumentException('Invalid Murmur worker request identifier.'));
            }

            return;
        } elseif ($type === 'whisper_send') {
            $this->receiveWhisper($worker, $request, $output, $message);
        } elseif ($type === 'presence_join' || $type === 'presence_leave') {
            $this->receivePresence($worker, $request, $output, $message);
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
            $this->pump();
        } elseif ($type === 'barrier') {
            $output->mark($this->log->head(), ['type' => 'barrier_done', 'request' => $request]);
        } elseif ($type === 'relay_send' && WorkerProtocol::node($node) && is_array($message['body'] ?? null)
            && is_int($message['deadline'] ?? null) && $message['deadline'] > hrtime(true)) {
            $target = array_search($node, $this->nodes, true);
            if ($target !== false) {
                $this->routes[$worker][$request] = [$target, $node, $message['deadline'], ($message['body']['type'] ?? null) === 'whisper'];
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
                if ($route[3] && $route[2] <= hrtime(true)) {
                    $this->result($origin, $request, $route[1], null, busy: true);

                    return;
                }
                $this->result($origin, $request, $route[1], is_array($message['body'] ?? null) ? $message['body'] : null, busy: ! is_array($message['body'] ?? null));
            }
        }
    }

    /** Route an admitted whisper to ready destinations with room. */
    protected function receiveWhisper(string $worker, string $request, WorkerOutput $output, array $message): void
    {
        $data = $message['data'] ?? null;
        $deadline = $message['deadline'] ?? null;
        if ($this->whisperBytes === 0 || ! is_string($data) || strlen($data) > $this->whisperBytes || ! is_int($deadline)
            || ! WorkerProtocol::validWhisper($data)) {
            $output->whisperResult($request, false);

            return;
        }

        $frame = Channel::encode(['type' => 'whisper', 'data' => $data]);
        $accepted = $deadline > hrtime(true);
        $destinations = [];
        $drops = 0;
        if ($accepted) {
            foreach ($this->outputs as $id => $destination) {
                if ($id === $worker || ! $destination->isReady()) {
                    continue;
                }
                if ($destination->canWhisper($frame)) {
                    $destinations[] = $destination;
                } else {
                    $drops++;
                }
            }
        }
        if ($output->whisperResult($request, $accepted, $drops)) {
            foreach ($destinations as $destination) {
                $destination->queueWhisper($frame);
            }
            $this->pump();
        }
    }

    /**
     * Size one tick of membership releases.
     *
     * Releases use at most half of the history that the slowest ready worker
     * can still let pass, and a fixed number of frame writes across workers.
     * One release per tick always proceeds, so a worker that stops draining
     * falls off the history instead of holding the departed members.
     */
    protected function releaseBudget(): int
    {
        $budget = min(intdiv($this->log->capacity(), self::RELEASE_HEADROOM), intdiv(static::RELEASE_WRITES, max(1, count($this->outputs))));
        foreach ($this->outputs as $output) {
            $room = $output->room();
            if ($room !== null) {
                $budget = min($budget, intdiv($room, self::RELEASE_HEADROOM));
            }
        }

        return max(1, $budget);
    }

    /** Validate and serialize a presence operation with publishes. */
    protected function receivePresence(string $worker, string $request, WorkerOutput $output, array $message): void
    {
        $topic = $message['topic'] ?? null;
        $entry = $message['entry'] ?? null;
        $deadline = $message['deadline'] ?? null;
        try {
            if ($this->presence === null || ! is_string($topic) || ! Topic::isPresence($topic)
                || ! Topic::isValid($topic) || ! is_string($entry) || preg_match('/\A[0-9a-f]{16}\.[0-9a-f]{32}\z/', $entry) !== 1
                || ! is_int($deadline)) {
                throw new InvalidArgumentException('Invalid Murmur worker presence request.');
            }
            if ($deadline <= hrtime(true) || ! $output->canReplyPresence()) {
                $output->rejectPresence($request);

                return;
            }

            if ($message['type'] === 'presence_join') {
                $member = Member::fromJson($message['data'] ?? null, $this->memberBytes);
                $reply = $this->presence->join($worker, $topic, $entry, $member);
            } else {
                $this->presence->leave($worker, $topic, $entry);
                $reply = ['status' => 'left'];
            }
            $output->markPresence($this->log->head(), ['type' => 'presence_result', 'request' => $request] + $reply);
            $this->pump();
        } catch (InvalidArgumentException $exception) {
            ErrorReporter::report($exception);
            $output->rejectPresence($request);
        }
    }

    /** Send pending batches to every worker. */
    protected function pump(): void
    {
        foreach ($this->outputs as $output) {
            $output->pump();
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
