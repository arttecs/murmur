<?php

use Arttecs\Murmur\Server\Process\BatchLog;
use Arttecs\Murmur\Server\Process\Channel;
use Arttecs\Murmur\Server\Process\Sequencer;
use Arttecs\Murmur\Server\Process\Supervisor;
use React\EventLoop\StreamSelectLoop;
use React\Stream\ThroughStream;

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

it('uses the larger snapshot frame limit only for supervisor output', function () {
    $report = static fn () => null;
    $sequencer = new Sequencer(new BatchLog(10), 1, 8192, inboundFrameLimit: 1024);
    $supervisor = new class(new StreamSelectLoop, 2, 1, '', $report, $report, $report, '127.0.0.1:0', sequencer: $sequencer) extends Supervisor
    {
        public function channel(ThroughStream $input, ThroughStream $output): Channel
        {
            return $this->workerChannel($input, $output);
        }
    };
    $input = new ThroughStream;
    $wire = new ThroughStream;
    $channel = $supervisor->channel($input, $wire);
    $snapshot = ['type' => 'presence_result', 'members' => array_fill(0, 100, '{"id":"member"}')];
    $written = [];
    $wire->on('data', function (string $frame) use (&$written): void {
        $written[] = $frame;
    });
    $received = [];
    $channel->receive(function (array $message) use (&$received): void {
        $received[] = $message;
    });

    expect($channel->send($snapshot))->toBeTrue()
        ->and($written)->toBe([Channel::encode($snapshot)]);
    $input->write(Channel::encode(['type' => 'ready']));
    $input->write(Channel::encode($snapshot));
    expect($received)->toBe([['type' => 'ready']])
        ->and($channel->writable())->toBeFalse();
});
