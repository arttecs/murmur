<?php

use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\Log\RedisEventLog;
use Clue\React\Redis\Client;
use React\EventLoop\StreamSelectLoop;
use React\Promise\Deferred;
use React\Promise\Timer\TimeoutException;

it('shares tail queries only with members that joined before the query was sent', function () {
    $loop = new StreamSelectLoop;
    $client = $this->createMock(Client::class);
    $replies = [];
    $client->expects($this->exactly(3))->method('__call')->willReturnCallback(function (string $command) use (&$replies) {
        expect($command)->toBe('xrevrange');
        $reply = new Deferred;
        $replies[] = $reply;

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
            ->and($results)->not->toHaveKey('late');

        $join('also late');
        $tick();
        expect($replies)->toHaveCount(3);
        $replies[2]->resolve([['11-0']]);
        expect($results['late'])->toBe('11-0')
            ->and($results['also late'])->toBe('11-0');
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
        expect($errors)->toHaveCount(2)
            ->and($errors[0])->toBe($errors[1])
            ->and($errors[0])->toBeInstanceOf($timedOut ? TimeoutException::class : RuntimeException::class);
    } finally {
        $log->close();
    }
})->with(['Redis error' => false, 'timeout' => true]);
