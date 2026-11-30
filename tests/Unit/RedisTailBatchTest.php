<?php

use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\Log\RedisEventLog;
use Clue\React\Redis\Client;
use React\EventLoop\LoopInterface;
use React\EventLoop\StreamSelectLoop;
use React\EventLoop\Timer\Timer;
use React\Promise\Deferred;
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

it('expires a queued member at its own deadline while the shared query is pending', function () {
    $loop = $this->createMock(LoopInterface::class);
    $timers = $ticks = [];
    $loop->method('addTimer')->willReturnCallback(function ($interval, $callback) use (&$timers) {
        return $timers[] = new Timer($interval, $callback);
    });
    $loop->method('futureTick')->willReturnCallback(function ($callback) use (&$ticks): void {
        $ticks[] = $callback;
    });
    $client = $this->createMock(Client::class);
    $reply = new Deferred;
    $client->expects($this->once())->method('__call')->willReturn($reply->promise());
    $log = new RedisEventLog('redis://127.0.0.1:6379', 'test', loop: $loop, queryTimeoutSeconds: 0.1);
    (new ReflectionProperty($log, 'replay'))->setValue($log, $client);
    $errors = [];
    $watch = static function (string $member) use ($log, &$errors): void {
        $log->tailAfterAttach()->catch(static function (Throwable $error) use ($member, &$errors): void {
            $errors[$member] = $error;
        });
    };

    try {
        $watch('active');
        array_shift($ticks)();
        $watch('queued');
        expect($timers)->toHaveCount(3)
            ->and($timers[2]->getInterval())->toBe(0.1);
        ($timers[0]->getCallback())();
        expect($errors)->not->toHaveKey('queued');
        ($timers[2]->getCallback())();
        expect($errors['queued'])->toBeInstanceOf(TimeoutException::class)
            ->and($ticks)->toBe([]);
        $reply->resolve([['10-0']]);
        expect($ticks)->toBe([]);
    } finally {
        $log->close();
    }
});
