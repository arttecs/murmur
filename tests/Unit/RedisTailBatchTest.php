<?php

use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\Log\RedisEventLog;
use Clue\React\Redis\Client;
use React\EventLoop\LoopInterface;
use React\EventLoop\StreamSelectLoop;
use React\EventLoop\Timer\Timer;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;
use React\Promise\Timer\TimeoutException;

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
    $log = new class('redis://127.0.0.1:6379', 'test', loop: $loop, queryTimeoutSeconds: 1.0) extends RedisEventLog
    {
        public float $now = 0.0;

        public array $replies = [];

        protected function tailClock(): float
        {
            return $this->now;
        }

        protected function query(Client $client, string $command, string|int ...$arguments): PromiseInterface
        {
            $reply = new Deferred;
            $this->replies[] = $reply;

            return $reply->promise();
        }
    };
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
