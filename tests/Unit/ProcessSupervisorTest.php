<?php

use Arttecs\Murmur\Server\Process\Supervisor;
use React\EventLoop\StreamSelectLoop;

function makeTestSupervisor(): Supervisor
{
    $report = static fn () => null;

    return new class(new StreamSelectLoop, 2, 1, '', $report, $report, $report, '127.0.0.1:0') extends Supervisor
    {
        public function retry(): ?float
        {
            $this->restart(1, 'test');
            $timer = $this->restarts[1] ?? null;
            if ($timer !== null) {
                $this->loop->cancelTimer($timer);
                unset($this->restarts[1]);
            }

            return $timer?->getInterval();
        }

        public function resetAfter(int $seconds): void
        {
            $this->resetBackoff(1, hrtime(true) - $seconds * 1_000_000_000);
        }

        public function stop(): void
        {
            $this->shutdown();
        }
    };
}

it('doubles restart delays up to a cap of thirty seconds', function () {
    $supervisor = makeTestSupervisor();
    $delays = array_map(fn () => $supervisor->retry(), range(1, 8));

    expect($delays)->toBe([1.0, 2.0, 4.0, 8.0, 16.0, 30.0, 30.0, 30.0]);
});

it('resets restart backoff after sixty seconds of readiness', function () {
    $supervisor = makeTestSupervisor();
    expect($supervisor->retry())->toBe(1.0);
    $supervisor->resetAfter(59);
    expect($supervisor->retry())->toBe(2.0);
    $supervisor->resetAfter(60);
    expect($supervisor->retry())->toBe(1.0);
});

it('does not schedule a restart once shutdown begins', function () {
    $supervisor = makeTestSupervisor();
    $supervisor->stop();
    expect($supervisor->retry())->toBeNull();
});
