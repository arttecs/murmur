<?php

use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\Log\RedisEventLog;
use Arttecs\Murmur\Server\Relay\RedisSubscriptionRelay;
use Clue\Redis\Protocol\Factory as ProtocolFactory;
use React\Promise\Deferred;
use React\Socket\ConnectionInterface;
use React\Socket\SocketServer;

use function React\Async\await;
use function React\Promise\Timer\timeout;

it('replaces a stalled redis reader and reports only the loss and recovery transitions', function () {
    $errorLog = tempnam(sys_get_temp_dir(), 'murmur');
    $previous = ini_set('error_log', $errorLog);
    $socket = new SocketServer('127.0.0.1:0');
    $log = new RedisEventLog(str_replace('tcp://', 'redis://', $socket->getAddress()), 'test');
    $delivered = new Deferred;
    $clients = [];
    $reads = [];
    $firstClosed = false;

    $socket->on('connection', function (ConnectionInterface $client) use (&$clients, &$reads, &$firstClosed): void {
        $clients[] = $client;
        $attempt = count($clients);
        $parser = (new ProtocolFactory)->createRequestParser();

        if ($attempt === 1) {
            $client->once('close', function () use (&$firstClosed): void {
                $firstClosed = true;
            });
        }

        $client->on('data', function (string $data) use ($parser, $client, $attempt, &$reads): void {
            foreach ($parser->pushIncoming($data) as $message) {
                $command = $message->getValueNative();

                if (strtoupper($command[0]) === 'XREVRANGE') {
                    $client->write("*1\r\n*2\r\n\$3\r\n1-0\r\n*0\r\n");

                    continue;
                }

                if (strtoupper($command[0]) === 'XINFO') {
                    $client->write("-ERR no such key\r\n");

                    continue;
                }

                if (strtoupper($command[0]) !== 'XREAD') {
                    continue;
                }

                $reads[] = $command;

                if ($attempt === 2) {
                    $client->close();
                } elseif ($attempt === 3 && count($reads) === 3) {
                    $client->write("*1\r\n*2\r\n\$4\r\ntest\r\n*1\r\n*2\r\n\$3\r\n2-0\r\n*6\r\n\$5\r\ntopic\r\n\$4\r\nnews\r\n\$4\r\nname\r\n\$9\r\nrecovered\r\n\$4\r\ndata\r\n\$4\r\nnull\r\n");
                }
            }
        });
    });

    try {
        $started = hrtime(true);
        $log->subscribe(fn (Event $event) => $delivered->resolve($event));
        $event = await(timeout($delivered->promise(), 14.0));

        expect($firstClosed)->toBeTrue();
        expect(hrtime(true) - $started)->toBeGreaterThanOrEqual(11_900_000_000);
        expect(array_map(fn (array $read) => array_slice($read, 1), array_slice($reads, 0, 3)))
            ->toBe(array_fill(0, 3, ['COUNT', '1000', 'BLOCK', '5000', 'STREAMS', 'test', '1-0']));
        expect((string) $event->id)->toBe('2-0');

        $lines = file($errorLog, FILE_IGNORE_NEW_LINES);
        expect($lines)->toHaveCount(2);
        expect($lines[0])->toContain('Murmur Redis reader lost its connection.');
        expect($lines[1])->toContain('Murmur Redis reader recovered.');
    } finally {
        $log->close();
        $socket->close();

        foreach ($clients as $client) {
            $client->close();
        }

        ini_set('error_log', (string) $previous);
        unlink($errorLog);
    }
});

it('reports trimmed history once across failed reader recoveries and again in a later outage', function () {
    $errorLog = tempnam(sys_get_temp_dir(), 'murmur');
    $previous = ini_set('error_log', $errorLog);
    $socket = new SocketServer('127.0.0.1:0');
    $key = 'test';
    $log = new RedisEventLog(str_replace('tcp://', 'redis://', $socket->getAddress()), $key);
    $clients = [];
    $gapChecks = [];
    $seen = [];
    $delivered = new Deferred;

    $socket->on('connection', function (ConnectionInterface $client) use (&$clients, &$gapChecks, $key): void {
        $clients[] = $client;
        $attempt = count($clients);
        $protocol = new ProtocolFactory;
        $parser = $protocol->createRequestParser();
        $serializer = $protocol->createSerializer();

        $client->on('data', function (string $data) use ($parser, $serializer, $client, $attempt, $key, &$gapChecks): void {
            foreach ($parser->pushIncoming($data) as $message) {
                $command = $message->getValueNative();
                $id = $attempt === 5 ? '5-0' : '3-0';
                $name = $attempt === 5 ? 'second-recovery' : 'first-recovery';

                switch (strtoupper($command[0])) {
                    case 'XREVRANGE':
                        $client->write($serializer->getReplyMessage([['1-0', []]]));
                        break;
                    case 'XINFO':
                        $gapChecks[] = $attempt;
                        $client->write($serializer->getReplyMessage(['length', 1, 'entries-added', 3, 'first-entry', [$id, []]]));
                        break;
                    case 'XREAD':
                        $cursor = $command[7];

                        if ($attempt < 4 || ($attempt === 4 && $cursor === '3-0')) {
                            $client->close();
                        } elseif ($cursor !== $id) {
                            $client->write($serializer->getReplyMessage([[$key, [[$id, ['topic', 'news', 'name', $name, 'data', 'null']]]]]));
                        }
                        break;
                }
            }
        });
    });

    try {
        $log->onGap(function () use (&$seen): void {
            $seen[] = 'gap';
        });
        $log->subscribe(function (Event $event) use (&$seen, $delivered): void {
            $seen[] = $event->name;

            if ($event->name === 'second-recovery') {
                $delivered->resolve(null);
            }
        });

        await(timeout($delivered->promise(), 7.0));

        expect($gapChecks)->toBe([2, 3, 4, 5]);
        expect($seen)->toBe(['gap', 'first-recovery', 'gap', 'second-recovery']);
    } finally {
        $log->close();
        $socket->close();

        foreach ($clients as $client) {
            $client->close();
        }

        ini_set('error_log', (string) $previous);
        unlink($errorLog);
    }
});

it('replaces a stalled subscription relay and becomes healthy again', function () {
    $socket = new SocketServer('127.0.0.1:0');
    $relay = new RedisSubscriptionRelay(str_replace('tcp://', 'redis://', $socket->getAddress()));
    $clients = [];
    $firstClosed = new Deferred;
    $subscribed = new Deferred;
    $recovered = new Deferred;
    $ping = false;

    $socket->on('connection', function (ConnectionInterface $client) use (&$clients, &$ping, $firstClosed, $subscribed, $recovered): void {
        $clients[] = $client;
        $attempt = count($clients);
        $protocol = new ProtocolFactory;
        $parser = $protocol->createRequestParser();
        $serializer = $protocol->createSerializer();
        if ($attempt === 1) {
            $client->once('close', fn () => $firstClosed->resolve(null));
        }

        $client->on('data', function (string $data) use ($client, $attempt, $parser, $serializer, &$ping, $subscribed, $recovered): void {
            foreach ($parser->pushIncoming($data) as $message) {
                $command = $message->getValueNative();
                if (strtolower($command[0]) === 'subscribe') {
                    $client->write($serializer->getReplyMessage(['subscribe', $command[1], 1]));
                    ($attempt === 1 ? $subscribed : $recovered)->resolve(null);
                } elseif (strtolower($command[0]) === 'ping') {
                    $ping = true;
                    if ($attempt > 1) {
                        $client->write($serializer->getReplyMessage(['pong', '']));
                    }
                }
            }
        });
    });

    try {
        expect($relay->healthy())->toBeFalse();
        $relay->listen(str_repeat('a', 16), fn () => []);
        await(timeout($subscribed->promise(), 1));
        \React\Async\delay(0.01);
        expect($relay->healthy())->toBeTrue();
        await(timeout($firstClosed->promise(), 8));
        expect($ping)->toBeTrue()->and($relay->healthy())->toBeFalse();
        await(timeout($recovered->promise(), 1));
        \React\Async\delay(0.01);
        expect($relay->healthy())->toBeTrue()
            ->and((new ReflectionProperty($relay, 'backoff'))->getValue($relay))->toBe(0.1);
    } finally {
        $relay->close();
        $socket->close();
        foreach ($clients as $client) {
            $client->close();
        }
    }
});
