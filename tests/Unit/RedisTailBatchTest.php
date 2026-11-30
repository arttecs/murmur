<?php

use Arttecs\Murmur\Server\Auth\JwtSubscriptionAuthorizer;
use Arttecs\Murmur\Server\ErrorReporter;
use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\Http\HeldConnection;
use Arttecs\Murmur\Server\Http\SseHandler;
use Arttecs\Murmur\Server\Hub;
use Arttecs\Murmur\Server\Log\RedisEventLog;
use Arttecs\Murmur\Server\Metrics;
use Arttecs\Murmur\Server\Replay;
use Arttecs\Murmur\Server\ServerConfig;
use Clue\React\Redis\Client;
use React\EventLoop\LoopInterface;
use React\EventLoop\StreamSelectLoop;
use React\EventLoop\Timer\Timer;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;
use React\Promise\Timer\TimeoutException;
use React\Stream\ThroughStream;

it('shares tail queries only with members that joined before the query was sent', function () {
    $loop = new StreamSelectLoop;
    $client = $this->createMock(Client::class);
    $replies = [];
    $onSend = null;
    $client->expects($this->exactly(3))->method('__call')->willReturnCallback(function (string $command) use (&$replies, &$onSend) {
        expect($command)->toBe('xrevrange');
        $reply = new Deferred(static function (callable $resolve, callable $reject): void {
            $reject(new RuntimeException('Shared reply cancelled'));
        });
        $replies[] = $reply;
        if (count($replies) === 1) {
            $onSend();
        }

        return $reply->promise();
    });

    $log = new RedisEventLog('redis://127.0.0.1:6379', 'test', loop: $loop);
    (new ReflectionProperty($log, 'replay'))->setValue($log, $client);
    $tick = static function () use ($loop): void {
        $loop->futureTick($loop->stop(...));
        $loop->run();
    };
    $results = [];
    $join = static function (string $name) use ($log, &$results) {
        return $log->tailAfterAttach()->then(
            function ($replay) use (&$results, $name): void {
                $results[$name] = (string) $replay->tail;
            },
            function (Throwable $error) use (&$results, $name): void {
                $results[$name] = $error;
            },
        );
    };

    $onSend = static fn () => $join('during send');

    try {
        $join('first');
        $cancel = $join('cancel');
        expect($replies)->toBe([]);
        $tick();
        expect($replies)->toHaveCount(1);

        $join('late');
        $cancel->cancel();
        $cursor = $log->since(new EventId(5, 0), [], 10);
        expect($replies)->toHaveCount(2);
        $replies[1]->resolve([['8-0']]);
        $cursor->then(function ($replay) use (&$results): void {
            $results['cursor'] = (string) $replay->tail;
        });

        $replies[0]->resolve([['10-0']]);
        expect($results['first'])->toBe('10-0')
            ->and($results['cancel'])->toBeInstanceOf(RuntimeException::class)
            ->and($results['cursor'])->toBe('8-0')
            ->and($results)->not->toHaveKey('late')
            ->and($results)->not->toHaveKey('during send');

        $join('also late');
        $tick();
        expect($replies)->toHaveCount(3);
        $replies[2]->resolve([['11-0']]);
        expect($results['late'])->toBe('11-0')
            ->and($results['also late'])->toBe('11-0')
            ->and($results['during send'])->toBe('11-0');
    } finally {
        $log->close();
    }
});

it('rejects every member of a failed or timed-out tail query', function (bool $timedOut) {
    $loop = new StreamSelectLoop;
    $client = $this->createMock(Client::class);
    $reply = new Deferred;
    $client->expects($this->once())->method('__call')->willReturn($reply->promise());

    $log = new RedisEventLog('redis://127.0.0.1:6379', 'test', loop: $loop, queryTimeoutSeconds: 0.01);
    (new ReflectionProperty($log, 'replay'))->setValue($log, $client);
    $failure = new RuntimeException('Redis failed');
    $errors = [];

    try {
        for ($index = 0; $index < 2; $index++) {
            $log->tailAfterAttach()->catch(function (Throwable $error) use (&$errors, $loop): void {
                $errors[] = $error;
                if (count($errors) === 2) {
                    $loop->stop();
                }
            });
        }

        if (! $timedOut) {
            $loop->futureTick(static fn () => $reply->reject($failure));
        }

        $loop->addTimer(1, $loop->stop(...));
        $loop->run();
        expect($errors)->toHaveCount(2);
        foreach ($errors as $error) {
            if ($timedOut) {
                expect($error)->toBeInstanceOf(TimeoutException::class);
            } else {
                expect($error)->toBe($failure);
            }
        }
    } finally {
        $log->close();
    }
})->with(['Redis error' => false, 'timeout' => true]);

it('expires queued tail members in admission order with one timer despite an early wake-up', function () {
    $loop = $this->createMock(LoopInterface::class);
    $timers = $ticks = [];
    $log = controllableRedisTailLog($loop, $timers, $ticks);
    $errors = [];
    $watch = static function (string $member) use ($log, &$errors): PromiseInterface {
        return $log->tailAfterAttach()->catch(static function (Throwable $error) use ($member, &$errors): void {
            $errors[$member] = $error;
        });
    };
    $fire = static function (float $time, float $interval) use ($log, &$timers): void {
        expect($timers)->toHaveCount(1);
        $timer = array_pop($timers);
        expect($timer->getInterval())->toBe($interval);
        $log->now = $time;
        ($timer->getCallback())();
    };

    try {
        $watch('active');
        array_shift($ticks)();
        $log->now = 0.25;
        $closed = $watch('closed');
        $log->now = 0.5;
        $watch('queued');
        $log->now = 0.75;
        $watch('last');
        $closed->cancel();

        $fire(0.875, 1.0);
        expect(array_keys($errors))->toBe(['closed']);
        $fire(1.0, 0.125);
        expect($errors['active'])->toBeInstanceOf(TimeoutException::class)
            ->and($errors)->not->toHaveKey('queued');
        $fire(1.5, 0.5);
        expect($errors['queued'])->toBeInstanceOf(TimeoutException::class)
            ->and($errors)->not->toHaveKey('last');
        $fire(1.75, 0.25);
        expect($errors['last'])->toBeInstanceOf(TimeoutException::class)
            ->and($timers)->toBe([])
            ->and($ticks)->toBe([]);

        $watch('settled');
        expect($log->replies)->toHaveCount(1);
        $log->replies[0]->resolve([['10-0']]);
        array_shift($ticks)();
        $log->replies[1]->resolve([['11-0']]);
        expect($timers)->toBe([])
            ->and($errors)->not->toHaveKey('settled');

        $watch('early query timeout');
        array_shift($ticks)();
        $log->replies[2]->reject(new TimeoutException(1.0, 'Early query timer'));
        expect($errors)->not->toHaveKey('early query timeout');
        $fire(2.75, 1.0);
        expect($errors['early query timeout'])->toBeInstanceOf(TimeoutException::class)
            ->and($timers)->toBe([]);

        $watch('shutdown');
        expect($timers)->toHaveCount(1);
        $log->close();
        expect($timers)->toBe([])
            ->and($errors['shutdown'])->toBeInstanceOf(RuntimeException::class);
    } finally {
        $log->close();
    }
});

function controllableRedisTailLog(LoopInterface $loop, array &$timers, array &$ticks): RedisEventLog
{
    $loop->method('addTimer')->willReturnCallback(function ($interval, $callback) use (&$timers) {
        $timer = new Timer($interval, $callback);
        $timers[spl_object_id($timer)] = $timer;

        return $timer;
    });
    $loop->method('cancelTimer')->willReturnCallback(function (Timer $timer) use (&$timers): void {
        unset($timers[spl_object_id($timer)]);
    });
    $loop->method('futureTick')->willReturnCallback(function ($callback) use (&$ticks): void {
        $ticks[] = $callback;
    });

    return new class('redis://127.0.0.1:6379', 'test', loop: $loop, queryTimeoutSeconds: 1.0) extends RedisEventLog
    {
        public float $now = 0.0;

        public array $replies = [];

        public int $replyCancellations = 0;

        /** Keep XREAD replies under the test's control. */
        protected function read(): void {}

        protected function tailClock(): float
        {
            return $this->now;
        }

        protected function query(Client $client, string $command, string|int ...$arguments): PromiseInterface
        {
            $reply = new Deferred(function (): void {
                $this->replyCancellations++;
            });
            $this->replies[] = $reply;

            return $reply->promise();
        }
    };
}

it('uses the first callback to decide whether an overdue Redis tail member attaches', function (bool $timerFirst) {
    $loop = $this->createMock(LoopInterface::class);
    $timers = $ticks = [];
    $log = controllableRedisTailLog($loop, $timers, $ticks);
    $metrics = new Metrics;
    $reports = 0;
    $countReport = static function () use (&$reports): void {
        $reports++;
    };
    $secret = str_repeat('x', 32);
    $handler = new SseHandler(
        new ServerConfig($secret),
        $log,
        new Hub,
        $loop,
        new JwtSubscriptionAuthorizer($secret),
        static fn () => true,
        $metrics,
    );
    $replay = new ReflectionMethod($handler, 'replay');
    $frames = [];
    $join = static function (string $name) use ($handler, $replay, $loop, &$frames): void {
        $stream = new ThroughStream;
        $stream->on('data', static function (string $frame) use (&$frames, $name): void {
            $frames[$name][] = $frame;
        });
        $connection = new HeldConnection($stream, loop: $loop);
        $replay->invoke($handler, $connection, null, ['news'])->then(static function ($snapshot) use ($connection): void {
            if ($snapshot !== null) {
                $connection->release($snapshot);
            }
        });
    };

    ErrorReporter::countUsing($countReport);
    try {
        $join('first');
        $log->now = 0.5;
        $join('sibling');
        array_shift($ticks)();
        $log->now = 1.25;

        if ($timerFirst) {
            $timer = array_pop($timers);
            ($timer->getCallback())();
        }

        expect($log->replyCancellations)->toBe(0);
        $log->replies[0]->resolve([['10-1']]);
        expect(implode('', $frames['sibling']))->toContain('id: 10-1
event: murmur.attached
')
            ->and($metrics->value('murmur_replay_failures_total'))->toBe($timerFirst ? 1 : 0)
            ->and($reports)->toBe($timerFirst ? 1 : 0)
            ->and($timers)->toBe([]);

        if ($timerFirst) {
            expect($frames)->not->toHaveKey('first');
        } else {
            expect(implode('', $frames['first']))->toContain('id: 10-1
event: murmur.attached
');
        }
    } finally {
        ErrorReporter::forget($countReport, null);
        $log->close();
    }
})->with(['reply callback first' => false, 'timer callback first' => true]);

it('does not invoke a removed deferred again while settling its batch', function () {
    $loop = $this->createMock(LoopInterface::class);
    $timers = $ticks = [];
    $log = controllableRedisTailLog($loop, $timers, $ticks);
    $sibling = null;
    $calls = [];
    try {
        $log->tailAfterAttach()->then(static function () use (&$sibling): void {
            $sibling->cancel();
        });
        $sibling = $log->tailAfterAttach();
        $sibling->catch(static function (Throwable $error) use (&$calls): void {
            $calls[] = $error->getMessage();
        });

        $deferred = (new ReflectionProperty($log, 'pendingTail'))->getValue($log)[1];
        foreach (['resolveCallback', 'rejectCallback'] as $name) {
            $property = new ReflectionProperty($deferred, $name);
            $callback = $property->getValue($deferred);
            $property->setValue($deferred, static function ($outcome) use ($callback, $name, &$calls): void {
                $calls[] = $name;
                $callback($outcome);
            });
        }

        array_shift($ticks)();
        $log->replies[0]->resolve([['10-1']]);
        expect($calls)->toBe(['The Redis tail sample was cancelled.']);
    } finally {
        $log->close();
    }
});

it('holds only mixed Redis attachments and releases them on reader progress or the admission deadline', function (string $release) {
    $loop = $this->createMock(LoopInterface::class);
    $timers = $ticks = [];
    $log = controllableRedisTailLog($loop, $timers, $ticks);
    $cursor = new ReflectionProperty(RedisEventLog::class, 'cursor');
    $cursor->setValue($log, '10-1');
    $finished = [];

    try {
        $log->tailAfterAttach(mixed: true)->then(function ($replay) use (&$finished): void {
            $finished['mixed'] = (string) $replay->tail;
        });
        $log->tailAfterAttach()->then(function ($replay) use (&$finished): void {
            $finished['ordinary'] = (string) $replay->tail;
        });
        array_shift($ticks)();
        $log->replies[0]->resolve([['10-3']]);
        expect($finished)->toBe(['ordinary' => '10-3'])->and($timers)->toHaveCount(1);

        $log->tailAfterAttach()->then(function ($replay) use (&$finished): void {
            $finished['next'] = (string) $replay->tail;
        });
        array_shift($ticks)();
        $log->replies[1]->resolve([['10-4']]);
        expect($finished)->toBe(['ordinary' => '10-3', 'next' => '10-4'])->and($timers)->toHaveCount(1);

        $advance = new ReflectionMethod(RedisEventLog::class, 'finishWaitingTail');
        $cursor->setValue($log, '10-2');
        $advance->invoke($log, false);
        expect($finished)->not->toHaveKey('mixed');

        match ($release) {
            'reader' => $cursor->setValue($log, '10-4'),
            'deadline' => $log->now = 1.0,
            'gap' => null,
        };

        if ($release === 'deadline') {
            $timer = array_pop($timers);
            ($timer->getCallback())();
        } else {
            $advance->invoke($log, $release === 'gap');
        }

        expect($finished['mixed'])->toBe('10-3')->and($timers)->toBe([]);
    } finally {
        $log->close();
    }
})->with(['reader', 'deadline', 'gap']);

it('keeps a mixed attachment held across two clean recovery replies', function () {
    $loop = $this->createMock(LoopInterface::class);
    $timers = $ticks = [];
    $log = controllableRedisTailLog($loop, $timers, $ticks);
    (new ReflectionProperty($log, 'cursor'))->setValue($log, '1-0');
    (new ReflectionProperty($log, 'readerDisconnected'))->setValue($log, true);
    $deliver = new ReflectionMethod($log, 'deliver');
    $stream = new ThroughStream;
    $frames = [];
    $stream->on('data', function (string $frame) use (&$frames): void {
        $frames[] = $frame;
    });
    $connection = new HeldConnection($stream);
    $hub = new Hub;
    $hub->attach($connection, ['ordinary', 'fresh']);
    $log->subscribe($hub->dispatch(...));

    try {
        $log->tailAfterAttach(mixed: true)->then(fn (Replay $sample) => $connection->release($sample, ['fresh']));
        array_shift($ticks)();
        $log->replies[0]->resolve([['2000-0']]);

        $first = array_map(static fn (int $id): array => ["{$id}-0", []], range(2, 1001));
        $deliver->invoke($log, $first);
        expect($frames)->toBe([]);

        $deliver->invoke($log, [
            ['1500-0', ['topic', 'ordinary', 'name', 'updated', 'data', 'null']],
            ['2000-0', ['topic', 'fresh', 'name', 'retained', 'data', 'null']],
        ]);
        expect($frames)->toBe([
            "id: 1500-0\nevent: updated\ndata: {\"topic\":\"ordinary\",\"data\":null}\n\n",
            "id: 2000-0\nevent: murmur.attached\ndata: {}\n\n",
        ]);
    } finally {
        $log->close();
    }
});

it('bounds canceled mixed tail entries while another waiter stays live', function () {
    $loop = $this->createMock(LoopInterface::class);
    $timers = $ticks = [];
    $log = controllableRedisTailLog($loop, $timers, $ticks);
    (new ReflectionProperty($log, 'cursor'))->setValue($log, '1-0');
    $order = new ReflectionProperty($log, 'waitingTailOrder');
    $position = null;

    try {
        $log->tailAfterAttach(mixed: true)->then(function (Replay $sample) use (&$position): void {
            $position = (string) $sample->tail;
        });
        array_shift($ticks)();
        $log->replies[0]->resolve([['2-0']]);

        for ($batch = 1; $batch <= 3; $batch++) {
            $canceled = [];
            for ($index = 0; $index < 80; $index++) {
                $request = $log->tailAfterAttach(mixed: true);
                $request->catch(static fn () => null);
                $canceled[] = $request;
            }
            array_shift($ticks)();
            $log->replies[$batch]->resolve([['3-0']]);
            foreach ($canceled as $request) {
                $request->cancel();
            }

            expect($order->getValue($log)->count())->toBeLessThanOrEqual(65)
                ->and($timers)->toHaveCount(1);
        }

        (new ReflectionMethod($log, 'deliver'))->invoke($log, [['2-0', []]]);
        expect($position)->toBe('2-0')
            ->and($order->getValue($log))->toBeNull()
            ->and($timers)->toBe([]);
    } finally {
        $log->close();
    }
});

it('releases a mixed attachment when a later retry confirms the same reader gap again', function () {
    $loop = $this->createMock(LoopInterface::class);
    $timers = $ticks = [];
    $log = controllableRedisTailLog($loop, $timers, $ticks);
    (new ReflectionProperty($log, 'cursor'))->setValue($log, '1-0');
    (new ReflectionProperty($log, 'readerDisconnected'))->setValue($log, true);
    (new ReflectionProperty($log, 'readerGapReported'))->setValue($log, true);
    $position = null;

    try {
        $log->tailAfterAttach(mixed: true)->then(function (Replay $sample) use (&$position): void {
            $position = (string) $sample->tail;
        });
        array_shift($ticks)();
        $log->replies[0]->resolve([['10-0']]);
        expect($position)->toBeNull();

        $before = array_keys($timers);
        (new ReflectionMethod($log, 'retryRead'))->invoke($log);
        $retry = $timers[array_values(array_diff(array_keys($timers), $before))[0]];
        ($retry->getCallback())($retry);
        $log->replies[1]->resolve(['first-entry', ['5-0', []], 'entries-added', 20, 'length', 5]);

        expect($position)->toBe('10-0');
    } finally {
        $log->close();
    }
});
