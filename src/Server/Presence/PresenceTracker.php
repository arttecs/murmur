<?php

namespace Arttecs\Murmur\Server\Presence;

use Arttecs\Murmur\Server\Auth\Member;
use Arttecs\Murmur\Server\ErrorReporter;
use Arttecs\Murmur\Server\Http\HeldConnection;
use Arttecs\Murmur\Server\Metrics;
use React\EventLoop\LoopInterface;
use React\EventLoop\TimerInterface;
use React\Promise\PromiseInterface;
use Throwable;

use function React\Promise\resolve;

/**
 * Reconcile connection topic changes with the presence store.
 *
 * @internal
 */
class PresenceTracker
{
    private array $entries = [];

    private ?TimerInterface $heartbeat = null;

    private bool $closed = false;

    private ?PromiseInterface $checking = null;

    private bool $reaping = false;

    private ?string $generation = null;

    public function __construct(
        private PresenceStore $store,
        private LoopInterface $loop,
        private string $node,
        private float $grace,
        private int $maxMemberBytes,
        private Metrics $metrics,
    ) {
        if (! $store instanceof MemoryPresenceStore) {
            $this->heartbeat = $loop->addPeriodicTimer(5, function (): void {
                $this->check()->catch(ErrorReporter::report(...));
                $this->reap();
            });
        }
    }

    /** Track presence for the topics currently authorized on the connection. */
    public function update(HeldConnection $connection, array $topics, array $members): void
    {
        $key = spl_object_id($connection);
        foreach ($this->entries[$key] ?? [] as $topic => $state) {
            if (! in_array($topic, $topics, true)) {
                $state->replacement = null;
                $this->drop($state);
            }
        }

        foreach ($topics as $topic) {
            if (! ($members[$topic] ?? null) instanceof Member) {
                continue;
            }

            if (isset($this->entries[$key][$topic])) {
                $state = $this->entries[$key][$topic];
                if (! $state->wanted && $state->replacement === null) {
                    if ($state->member->id !== $members[$topic]->id) {
                        $state->replacement = $members[$topic];
                        $state->due = true;
                        $this->cancel($state);
                        $this->run($state);

                        continue;
                    }

                    $state->wanted = true;
                    $state->due = false;
                    $state->refresh = true;
                    $this->cancel($state);
                    $this->run($state);
                }

                continue;
            }

            $this->start($connection, $topic, $members[$topic]);
        }
    }

    /** Drop memberships for the closing connection. */
    public function detach(HeldConnection $connection, string $reason): void
    {
        foreach ($this->entries[spl_object_id($connection)] ?? [] as $state) {
            $state->replacement = null;
            if ($reason === 'shutdown') {
                $this->forget($state);

                continue;
            }

            $this->drop($state);
        }
    }

    /** Count entries this worker believes are joined. */
    public function count(): int
    {
        $count = 0;
        foreach ($this->entries as $topics) {
            foreach ($topics as $state) {
                $count += (int) $state->joined;
            }
        }

        return $count;
    }

    /** Stop presence operations and release the store. */
    public function close(): void
    {
        $this->closed = true;
        if ($this->heartbeat !== null) {
            $this->loop->cancelTimer($this->heartbeat);
        }

        foreach ($this->entries as $topics) {
            foreach ($topics as $state) {
                if (! $state->wanted && $this->store instanceof MemoryPresenceStore) {
                    $this->store->leave($state->topic, $state->entry)->catch(ErrorReporter::report(...));
                }
                $this->forget($state);
            }
        }

        $this->store->close()->catch(ErrorReporter::report(...));
    }

    private function checkLease(): PromiseInterface
    {
        return $this->checking ??= $this->store->heartbeat()->then(function (string $generation): void {
            $previous = $this->generation;
            $this->generation = $generation;
            if (! $this->closed && $previous !== null && $previous !== $generation) {
                $this->refresh();
            }
        });
    }

    /** Renew the lease and refresh only if the reap generation changed. */
    public function check(): PromiseInterface
    {
        $check = $this->checkLease();

        return $check->finally(function () use ($check): void {
            if ($this->checking === $check) {
                $this->checking = null;
            }
        });
    }

    private function reap(): void
    {
        if ($this->closed || $this->reaping) {
            return;
        }

        $this->reaping = true;
        $this->store->reap()->then(function (bool $more): void {
            $this->reaping = false;
            if ($more && ! $this->closed) {
                $this->loop->futureTick($this->reap(...));
            }
        }, function (Throwable $error): void {
            $this->reaping = false;
            ErrorReporter::report($error);
        });
    }

    /** Refresh held memberships after losing log history or a Redis lease. */
    public function refresh(): void
    {
        foreach ($this->entries as $topics) {
            foreach ($topics as $state) {
                if ($state->wanted) {
                    $state->refresh = true;
                    $state->series++;
                    $this->run($state);
                }
            }
        }
    }

    private function start(HeldConnection $connection, string $topic, Member $member): void
    {
        $state = new PresenceEntry($connection, $topic, $this->node.'.'.$connection->handle, $member);
        $this->entries[spl_object_id($connection)][$topic] = $state;
        $this->run($state);
    }

    private function drop(PresenceEntry $state): void
    {
        if (! $state->wanted) {
            return;
        }

        $state->wanted = false;
        $state->failure = null;
        $state->series++;
        $state->connection->discardPresence($state->topic);
        $state->refresh = false;
        $this->cancel($state);
        if ($this->grace === 0.0) {
            $state->due = true;
            $this->loop->futureTick(fn () => $this->run($state));

            return;
        }

        $state->timer = $this->loop->addTimer($this->grace, function () use ($state): void {
            $state->timer = null;
            $state->due = true;
            $this->run($state);
        });
    }

    private function run(PresenceEntry $state): void
    {
        if ($this->closed || $state->busy || $state->forgotten) {
            return;
        }

        if (! $state->wanted) {
            if ($state->due) {
                $state->busy = true;
                $this->store->leave($state->topic, $state->entry)->then(function () use ($state): void {
                    $state->busy = false;
                    if ($state->joined) {
                        $this->metrics->increment('murmur_presence_leaves_total');
                    }
                    $state->joined = false;
                    if ($state->wanted) {
                        $this->run($state);
                    } else {
                        $this->forget($state);
                        if ($state->replacement !== null && ! $this->closed && ! $state->connection->isClosed()) {
                            $this->start($state->connection, $state->topic, $state->replacement);
                        }
                    }
                }, function (Throwable $error) use ($state): void {
                    $state->busy = false;
                    ErrorReporter::report($error);
                    $this->retry($state);
                });
            }

            return;
        }

        if (! $state->refresh || $state->timer !== null) {
            return;
        }

        $state->refresh = false;
        $state->series++;
        $state->busy = true;
        $join = function () use ($state): PromiseInterface {
            if ($this->closed || $state->forgotten || ! $state->wanted) {
                return resolve(PresenceFailure::Full);
            }

            $state->connection->samplePresence($state->topic);

            return $this->store->join($state->topic, $state->entry, $state->member);
        };
        $operation = $this->generation === null && ! $this->store instanceof MemoryPresenceStore
            ? $this->check()->then($join)
            : $join();

        $operation->then(function (PresenceSnapshot|PresenceFailure $result) use ($state): void {
            if ($result instanceof PresenceSnapshot) {
                if (! $state->joined && ! $state->forgotten) {
                    $this->metrics->increment('murmur_presence_joins_total');
                }
                $state->joined = true;
                if ($state->wanted && ! $state->forgotten && ! $state->refresh) {
                    $this->snapshot($state, $result);
                }
            } elseif ($state->wanted && ! $state->forgotten && ! $state->refresh) {
                $state->joined = false;
                $this->failed($state, $result->value);
            }
        }, function (Throwable $error) use ($state): void {
            ErrorReporter::report($error);
            if ($state->wanted && ! $state->forgotten && ! $state->refresh) {
                $this->failed($state, 'unavailable');
                $this->retry($state);
            }
        })->finally(function () use ($state): void {
            $state->busy = false;
            $this->run($state);
        })->catch(ErrorReporter::report(...));
    }

    private function snapshot(PresenceEntry $state, PresenceSnapshot $result): void
    {
        $connection = $state->connection;
        $frames = PresenceFrames::snapshot($state->topic, $result, $connection->presenceChunkBytes());
        $series = ++$state->series;
        $connection->queuePresence($state->topic, function () use ($state, $connection, $frames, $series): bool {
            if (! $state->wanted || $state->forgotten || $state->series !== $series) {
                return true;
            }

            if ($connection->presenceCount($state->topic) > PresenceFrames::SNAPSHOT_TAIL) {
                $this->metrics->increment('murmur_presence_failures_total', labels: ['reason' => 'churn']);
                $connection->forgetPresence($state->topic);
                $this->retry($state);

                return true;
            }

            try {
                [$frame, $last] = $frames->current();
                $connection->sendImmediately($frame);
                if (! $last) {
                    $frames->next();

                    return false;
                }
            } catch (Throwable $error) {
                ErrorReporter::report($error);
                $this->failed($state, 'unavailable');
                $this->retry($state);

                return true;
            }

            $state->failure = null;
            $state->backoff = 0.25;
            $connection->forgetPresence($state->topic);

            return true;
        });
    }

    private function failed(PresenceEntry $state, string $reason): void
    {
        $this->metrics->increment('murmur_presence_failures_total', labels: ['reason' => $reason]);
        if ($state->failure === $reason) {
            return;
        }

        $state->failure = $reason;
        $this->frame($state, 'failed', ['reason' => $reason]);
    }

    private function frame(PresenceEntry $state, string $type, array $data): void
    {
        $state->connection->queuePresence($state->topic, function () use ($state, $type, $data): bool {
            if ($state->wanted && ! $state->forgotten) {
                $state->connection->sendImmediately('event: murmur.presence.'.$type."\ndata: ".json_encode(['topic' => $state->topic] + $data, JSON_THROW_ON_ERROR)."\n\n");
            }

            return true;
        });
    }

    private function retry(PresenceEntry $state): void
    {
        if ($this->closed || $state->forgotten || $state->timer !== null) {
            return;
        }

        $state->timer = $this->loop->addTimer($state->backoff, function () use ($state): void {
            $state->timer = null;
            $state->refresh = $state->wanted;
            $this->run($state);
        });
        $state->backoff = min(5.0, $state->backoff * 2);
    }

    private function cancel(PresenceEntry $state): void
    {
        if ($state->timer !== null) {
            $this->loop->cancelTimer($state->timer);
            $state->timer = null;
        }
    }

    private function forget(PresenceEntry $state): void
    {
        $state->forgotten = true;
        $state->connection->discardPresence($state->topic);
        $this->cancel($state);
        $key = spl_object_id($state->connection);
        unset($this->entries[$key][$state->topic]);
        if (($this->entries[$key] ?? []) === []) {
            unset($this->entries[$key]);
        }
    }
}
