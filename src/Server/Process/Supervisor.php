<?php

namespace Arttecs\Murmur\Server\Process;

use Arttecs\Murmur\Server\PeriodicTimer;
use Closure;
use InvalidArgumentException;
use React\ChildProcess\Process;
use React\EventLoop\LoopInterface;
use React\EventLoop\TimerInterface;
use React\Socket\SocketServer;
use React\Stream\ReadableStreamInterface;
use React\Stream\WritableStreamInterface;
use RuntimeException;
use Throwable;

/**
 * Manage the server processes sharing the listening address.
 *
 * @internal
 */
class Supervisor
{
    /** Seconds allowed for each new child to become ready. */
    protected const READY_TIMEOUT = 30;

    /** Seconds without a ready worker before the supervisor fails. */
    protected const OUTAGE_TIMEOUT = 60;

    /** @var array<int, TimerInterface> Readiness timers keyed by worker index. */
    protected array $readiness = [];

    /** @var array<int, string> Exit reasons reaped directly by the supervisor, keyed by PID. */
    protected array $reaped = [];

    /** The deadline for an uninterrupted period without any ready workers. */
    protected ?TimerInterface $outage = null;

    /** @var array<int, Process> */
    protected array $children = [];

    /** @var array<int, TimerInterface> */
    protected array $restarts = [];

    /** @var array<int, int> */
    protected array $backoff = [];

    /** @var array<int, int> Monotonic readiness timestamps keyed by worker index. */
    protected array $ready = [];

    /** Whether all workers have become ready together. */
    protected bool $started = false;

    /** Whether shutdown has started. */
    protected bool $stopping = false;

    /** Whether the supervisor must exit with a failure status. */
    protected bool $failed = false;

    /** The deadline for graceful shutdown. */
    protected ?TimerInterface $deadline = null;

    /** Configure the worker group, callbacks, and supervision deadlines. */
    public function __construct(
        protected LoopInterface $loop,
        protected int $count,
        protected float $grace,
        protected string $command,
        protected Closure $listening,
        protected Closure $reportRestart,
        protected Closure $reportFailure,
        protected string $address,
        protected float $readyTimeout = self::READY_TIMEOUT,
        protected float $outageTimeout = self::OUTAGE_TIMEOUT,
        protected ?Closure $notice = null,
        protected ?Sequencer $sequencer = null,
    ) {}

    /** Reserve the address and supervise its worker processes. */
    public function run(): int
    {
        try {
            $lock = $this->openLock();
        } catch (RuntimeException $error) {
            $this->report($this->reportFailure, $error->getMessage());

            return 1;
        }

        try {
            if (! flock($lock, LOCK_EX | LOCK_NB, $wouldBlock)) {
                $this->report($this->reportFailure, $wouldBlock === 1
                    ? "Another Murmur supervisor holds the lock for port {$this->port()}."
                    : "Murmur could not lock the supervisor lock for port {$this->port()}.");

                return 1;
            }

            try {
                $probe = new SocketServer($this->address, ['tcp' => ['so_reuseport' => false]], $this->loop);
                $probe->close();
            } catch (InvalidArgumentException|RuntimeException $error) {
                $this->report($this->reportFailure, $error->getMessage());

                return 1;
            }

            if ($this->notice !== null) {
                $this->report($this->notice);
            }

            return $this->supervise();
        } finally {
            fclose($lock);
        }
    }

    /** Get the port that keys the supervisor lock, whatever the spelling of the host. */
    protected function port(): string
    {
        return substr((string) strrchr($this->address, ':'), 1);
    }

    /**
     * Open the lock file in a directory only the current user can reach.
     *
     * @return resource
     *
     * @throws RuntimeException
     */
    protected function openLock(): mixed
    {
        $user = $this->currentUser();
        $directory = $this->lockRoot().'/murmur-'.$user;
        clearstatcache(true, $directory);

        if (@lstat($directory) === false) {
            @mkdir($directory, 0700);
            clearstatcache(true, $directory);
        }

        $stat = @lstat($directory);

        if ($stat === false || ($stat['mode'] & 0170000) !== 0040000 || $stat['uid'] !== $user || ($stat['mode'] & 0077) !== 0) {
            throw new RuntimeException("Murmur requires [{$directory}] to be a directory owned by the current user with mode 0700.");
        }

        $lock = @fopen($directory.'/serve-'.$this->port().'.lock', 'ce');

        if ($lock === false) {
            throw new RuntimeException("Murmur could not open the supervisor lock for port {$this->port()}.");
        }

        return $lock;
    }

    /** Get the directory that holds the per-user lock directory. */
    protected function lockRoot(): string
    {
        return rtrim(sys_get_temp_dir(), '/');
    }

    /**
     * Get the effective user ID, read from a new file when ext-posix is missing.
     *
     * @throws RuntimeException
     */
    protected function currentUser(): int
    {
        if (function_exists('posix_geteuid')) {
            return posix_geteuid();
        }

        $file = @tempnam($this->lockRoot(), 'murmur');
        $owner = $file === false ? false : @fileowner($file);

        if ($file !== false) {
            @unlink($file);
        }

        if ($owner === false) {
            throw new RuntimeException('Murmur could not determine the current user for the supervisor lock.');
        }

        return $owner;
    }

    /** Run the monitor and clean up all children and timers when it stops. */
    protected function supervise(): int
    {
        $stop = fn () => $this->loop->futureTick($this->shutdown(...));

        foreach ([SIGTERM, SIGINT] as $signal) {
            $this->loop->addSignal($signal, $stop);
        }

        $monitor = new PeriodicTimer($this->loop, Sequencer::MONITOR_INTERVAL, $this->pollExitedChildren(...));

        try {
            for ($index = 1; $index <= $this->count; $index++) {
                if (! $this->launch($index)) {
                    break;
                }
            }

            if ($this->children !== []) {
                $this->loop->run();
            }
        } finally {
            $monitor->cancel();
            $this->cancelOutage();

            foreach ([SIGTERM, SIGINT] as $signal) {
                $this->loop->removeSignal($signal, $stop);
            }

            if ($this->deadline !== null) {
                $this->loop->cancelTimer($this->deadline);
            }

            foreach (array_merge($this->restarts, $this->readiness) as $timer) {
                $this->loop->cancelTimer($timer);
            }

            foreach ($this->children as $process) {
                $process->removeAllListeners('exit');
                $process->terminate(SIGKILL);
                foreach ($process->pipes as $pipe) {
                    $pipe->removeAllListeners('close');
                }
                $process->close();
            }
        }

        return $this->failed ? 1 : 0;
    }

    /** Size the worker pipes independently because only outbound frames carry snapshots. */
    protected function workerChannel(ReadableStreamInterface $input, WritableStreamInterface $output): Channel
    {
        return $this->sequencer === null
            ? new Channel($input, $output)
            : new Channel($input, $output, $this->sequencer->inboundFrameLimit(), $this->sequencer->frameLimit());
    }

    /** Launch a worker and monitor its readiness and exit. */
    protected function launch(int $index): bool
    {
        try {
            $process = new Process('exec '.$this->command.' --internal-worker='.$index, null, null, [
                STDIN, STDERR, STDERR,
                Channel::INPUT => ['pipe', 'r'],
                Channel::OUTPUT => ['pipe', 'w'],
            ]);
            $process->start($this->loop, 0.01);
        } catch (RuntimeException $error) {
            if ($this->started) {
                $this->restart($index, $error->getMessage());
            } else {
                $this->fail($index, $error->getMessage());
            }

            return false;
        }

        $this->children[$index] = $process;
        $pid = $process->getPid();
        $failure = null;
        $kill = static function (string $reason) use ($process, &$failure): void {
            $failure ??= $reason;
            $process->terminate(SIGKILL);
        };
        $this->readiness[$index] = $this->loop->addTimer($this->readyTimeout, function (TimerInterface $timer) use ($index, $kill): void {
            if (($this->readiness[$index] ?? null) === $timer) {
                unset($this->readiness[$index]);
                $kill('readiness deadline expired');
            }
        });
        $channel = $this->workerChannel($process->pipes[Channel::OUTPUT], $process->pipes[Channel::INPUT]);
        try {
            $worker = $this->sequencer?->attach($channel, $kill);
        } catch (Throwable $error) {
            $worker = null;
            $kill('could not attach its channel: '.$error->getMessage());
        }
        $channel->receive(function (array $message) use ($index, $worker, &$failure): void {
            if ($failure !== null) {
                return;
            }

            if ($worker !== null) {
                $this->sequencer->receive($worker, $message);
            }

            if ($this->stopping || isset($this->ready[$index]) || ($message['type'] ?? null) !== 'ready'
                || ! is_string($message['address'] ?? null)) {
                return;
            }

            $this->cancelReadiness($index);
            $this->ready[$index] = hrtime(true);
            $this->cancelOutage();
            if (! $this->started && count($this->ready) === $this->count) {
                $this->started = true;
                $this->report($this->listening, $message['address'], $this->count);
            }
        }, fn () => $kill('invalid channel frame'));

        $process->on('exit', function (?int $code, ?int $signal) use ($index, $pid, $worker, &$failure): void {
            if ($worker !== null) {
                $this->sequencer->detach($worker);
            }
            $readyAt = $this->ready[$index] ?? null;
            $status = $failure ?? $this->reaped[$pid] ?? ($signal === null ? 'exit code '.($code ?? 'unknown') : "signal {$signal}");
            unset($this->children[$index], $this->ready[$index], $this->reaped[$pid]);
            $this->cancelReadiness($index);

            if ($this->stopping) {
                if ($this->children === []) {
                    $this->loop->stop();
                }

                return;
            }

            if (! $this->started) {
                $this->fail($index, $status);

                return;
            }

            $this->resetBackoff($index, $readyAt);
            if ($this->ready === [] && $this->outage === null) {
                $this->outage = $this->loop->addTimer($this->outageTimeout, function (TimerInterface $timer): void {
                    if ($this->outage !== $timer) {
                        return;
                    }

                    $this->outage = null;
                    $this->failed = true;
                    $this->report($this->reportFailure, "No Murmur server worker has been ready for {$this->outageTimeout} seconds.");
                    $this->shutdown();
                });
            }

            $this->restart($index, $status);
        });

        return true;
    }

    /**
     * Reap exited processes even when a descendant inherited the output pipe.
     */
    protected function pollExitedChildren(): void
    {
        $this->sequencer?->checkProgress();

        if (getmypid() === 1) {
            $this->reapChildren();
        }

        foreach ($this->children as $process) {
            if (! $process->isRunning()) {
                $this->loop->futureTick($process->pipes[Channel::OUTPUT]->close(...));
            }
        }
    }

    /** Reap adopted children as PID 1 and retain statuses for tracked workers. */
    protected function reapChildren(): void
    {
        $pids = array_map(static fn (Process $process) => $process->getPid(), $this->children);
        while (($pid = pcntl_waitpid(-1, $status, WNOHANG)) > 0) {
            if (in_array($pid, $pids, true)) {
                $this->reaped[$pid] = pcntl_wifsignaled($status)
                    ? 'signal '.pcntl_wtermsig($status)
                    : 'exit code '.pcntl_wexitstatus($status);
            }
        }
    }

    /** Cancel the deadline for a particular launch. */
    protected function cancelReadiness(int $index): void
    {
        if (isset($this->readiness[$index])) {
            $this->loop->cancelTimer($this->readiness[$index]);
            unset($this->readiness[$index]);
        }
    }

    /** Cancel the outage deadline when readiness returns or shutdown starts. */
    protected function cancelOutage(): void
    {
        if ($this->outage !== null) {
            $this->loop->cancelTimer($this->outage);
            $this->outage = null;
        }
    }

    /** Forget previous crashes after a worker has served for a minute. */
    protected function resetBackoff(int $index, ?int $readyAt): void
    {
        if ($readyAt !== null && hrtime(true) - $readyAt >= 60_000_000_000) {
            unset($this->backoff[$index]);
        }
    }

    /** Run an output callback without letting a failing handler stop supervision. */
    protected function report(Closure $callback, mixed ...$arguments): void
    {
        try {
            $callback(...$arguments);
        } catch (Throwable $error) {
            error_log(trim(implode(' ', array_filter($arguments, is_scalar(...))).' ('.$error->getMessage().')'));
        }
    }

    /** Report an initial worker failure and stop its siblings. */
    protected function fail(int $index, string $reason): void
    {
        $this->failed = true;
        $this->report($this->reportFailure, "Murmur server worker {$index} exited during startup ({$reason}).");
        $this->shutdown();
    }

    /** Schedule a replacement with exponential backoff. */
    protected function restart(int $index, string $reason): void
    {
        if ($this->stopping) {
            return;
        }

        $delay = $this->backoff[$index] ?? 1;
        $this->backoff[$index] = min(30, 2 * $delay);
        $this->report($this->reportRestart, "Murmur server worker {$index} stopped ({$reason}). Restarting in {$delay}s.");
        $this->restarts[$index] = $this->loop->addTimer($delay, function () use ($index): void {
            unset($this->restarts[$index]);

            if (! $this->stopping) {
                $this->launch($index);
            }
        });
    }

    /** Stop launching workers and allow existing workers to drain. */
    protected function shutdown(): void
    {
        if ($this->stopping) {
            return;
        }

        $this->stopping = true;
        $this->cancelOutage();
        foreach (array_keys($this->readiness) as $index) {
            $this->cancelReadiness($index);
        }

        foreach ($this->restarts as $timer) {
            $this->loop->cancelTimer($timer);
        }
        $this->restarts = [];

        if ($this->children === []) {
            $this->loop->stop();

            return;
        }

        foreach ($this->children as $process) {
            $process->terminate(SIGTERM);
        }

        $this->deadline = $this->loop->addTimer($this->grace + 1.0, function (): void {
            foreach ($this->children as $process) {
                $process->terminate(SIGKILL);
            }
        });
    }
}
