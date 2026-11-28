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

it('refuses a lock directory that other users can reach', function () {
    $root = sys_get_temp_dir().'/murmur-lock-'.bin2hex(random_bytes(8));
    mkdir($root);
    $directory = $root.'/murmur-'.posix_geteuid();
    mkdir($directory, 0755);
    chmod($directory, 0755);
    $messages = [];
    $silent = static fn () => null;
    $failure = function (string $message) use (&$messages): void {
        $messages[] = $message;
    };

    $supervisor = new class(new StreamSelectLoop, 2, 1, '', $silent, $silent, $failure, '127.0.0.1:1', root: $root) extends Supervisor
    {
        public function __construct(mixed ...$arguments)
        {
            $this->root = $arguments['root'];
            unset($arguments['root']);
            parent::__construct(...$arguments);
        }

        public string $root;

        protected function lockRoot(): string
        {
            return $this->root;
        }
    };

    try {
        expect($supervisor->run())->toBe(1);
        expect($messages)->toHaveCount(1);
        expect($messages[0])->toContain('owned by the current user with mode 0700');
        expect(glob($directory.'/*'))->toBe([]);
    } finally {
        rmdir($directory);
        rmdir($root);
    }
})->skip(! extension_loaded('posix'));

it('refuses a lock directory that is a symbolic link', function () {
    $root = sys_get_temp_dir().'/murmur-lock-'.bin2hex(random_bytes(8));
    mkdir($root);
    mkdir($root.'/target', 0700);
    $directory = $root.'/murmur-'.posix_geteuid();
    symlink($root.'/target', $directory);
    $messages = [];
    $silent = static fn () => null;
    $failure = function (string $message) use (&$messages): void {
        $messages[] = $message;
    };

    $supervisor = new class(new StreamSelectLoop, 2, 1, '', $silent, $silent, $failure, '127.0.0.1:1', root: $root) extends Supervisor
    {
        public function __construct(mixed ...$arguments)
        {
            $this->root = $arguments['root'];
            unset($arguments['root']);
            parent::__construct(...$arguments);
        }

        public string $root;

        protected function lockRoot(): string
        {
            return $this->root;
        }
    };

    try {
        expect($supervisor->run())->toBe(1);
        expect($messages[0])->toContain('owned by the current user with mode 0700');
        expect(glob($root.'/target/*'))->toBe([]);
    } finally {
        unlink($directory);
        rmdir($root.'/target');
        rmdir($root);
    }
})->skip(! extension_loaded('posix'));
