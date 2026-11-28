<?php

namespace Arttecs\Murmur\Server\Process;

use Arttecs\Murmur\Server\PeriodicTimer;
use Closure;
use React\ChildProcess\Process;
use React\EventLoop\LoopInterface;
use React\EventLoop\TimerInterface;
use RuntimeException;

/**
 * Manage the server processes sharing the listening address.
 *
 * @internal
 */
final class Supervisor
{
    /** @var array<int, Process> */
    private array $children = [];

    /** @var array<int, TimerInterface> */
    private array $restarts = [];

    /** @var array<int, int> */
    private array $backoff = [];

    /** @var array<int, true> */
    private array $ready = [];

    private bool $started = false;

    private bool $stopping = false;

    private bool $failed = false;

    private ?TimerInterface $deadline = null;

    public function __construct(
        private LoopInterface $loop,
        private int $count,
        private float $grace,
        private string $command,
        private Closure $listening,
        private Closure $reportRestart,
        private Closure $reportFailure,
    ) {}

    public function run(): int
    {
        $stop = fn () => $this->loop->futureTick($this->shutdown(...));

        foreach ([SIGTERM, SIGINT] as $signal) {
            $this->loop->addSignal($signal, $stop);
        }

        $monitor = new PeriodicTimer($this->loop, 0.1, $this->pollExitedChildren(...));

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

            foreach ([SIGTERM, SIGINT] as $signal) {
                $this->loop->removeSignal($signal, $stop);
            }

            if ($this->deadline !== null) {
                $this->loop->cancelTimer($this->deadline);
            }

            foreach ($this->restarts as $timer) {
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

    private function launch(int $index): bool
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
        $startedAt = hrtime(true);
        $channel = new Channel($process->pipes[Channel::OUTPUT], $process->pipes[Channel::INPUT]);
        $channel->receive(function (array $message) use ($index): void {
            if ($this->stopping || $this->started || ($message['type'] ?? null) !== 'ready'
                || ! is_string($message['address'] ?? null)) {
                return;
            }

            $this->ready[$index] = true;
            if (count($this->ready) === $this->count) {
                $this->started = true;
                ($this->listening)($message['address'], $this->count);
            }
        });

        $process->on('exit', function (?int $code, ?int $signal) use ($index, $startedAt): void {
            unset($this->children[$index], $this->ready[$index]);

            if ($this->stopping) {
                if ($this->children === []) {
                    $this->loop->stop();
                }

                return;
            }

            $status = $signal === null ? 'exit code '.($code ?? 'unknown') : "signal {$signal}";
            if (! $this->started) {
                $this->fail($index, $status);

                return;
            }

            if (hrtime(true) - $startedAt >= 60_000_000_000) {
                unset($this->backoff[$index]);
            }

            $this->restart($index, $status);
        });

        return true;
    }

    /**
     * Reap exited processes even when a descendant inherited the output pipe.
     */
    private function pollExitedChildren(): void
    {
        foreach ($this->children as $process) {
            if (! $process->isRunning()) {
                $this->loop->futureTick($process->pipes[Channel::OUTPUT]->close(...));
            }
        }
    }

    private function fail(int $index, string $reason): void
    {
        $this->failed = true;
        ($this->reportFailure)("Murmur server worker {$index} exited during startup ({$reason}).");
        $this->shutdown();
    }

    private function restart(int $index, string $reason): void
    {
        $delay = $this->backoff[$index] ?? 1;
        $this->backoff[$index] = min(30, 2 * $delay);
        ($this->reportRestart)("Murmur server worker {$index} stopped ({$reason}). Restarting in {$delay}s.");
        $this->restarts[$index] = $this->loop->addTimer($delay, function () use ($index): void {
            unset($this->restarts[$index]);

            if (! $this->stopping) {
                $this->launch($index);
            }
        });
    }

    private function shutdown(): void
    {
        if ($this->stopping) {
            return;
        }

        $this->stopping = true;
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
