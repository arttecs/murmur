<?php

use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\Log\ReplicaEventLog;
use Arttecs\Murmur\Server\Process\Channel;
use Arttecs\Murmur\Server\Process\WorkerBus;
use Arttecs\Murmur\Server\Process\WorkerProtocol;
use Arttecs\Murmur\Server\Relay\ChannelSubscriptionRelay;
use React\EventLoop\Loop;
use Symfony\Component\Console\Input\ArgvInput;

require dirname(__DIR__, 2).'/vendor/autoload.php';

function atomicTestWrite(string $path, string $contents): void
{
    $temporary = $path.'.'.getmypid().'.tmp';
    file_put_contents($temporary, $contents);
    rename($temporary, $path);
}

$index = (int) (new ArgvInput)->getParameterOption('--internal-worker');
$directory = getenv('MURMUR_TEST_WORKERS');
$loop = Loop::get();
$channel = Channel::inherited($loop, WorkerProtocol::frameLimit(65536, 100, 50, 2048, 100, 4096));
$relay = new ChannelSubscriptionRelay($channel, $loop);
$log = new ReplicaEventLog(100);
$bus = new WorkerBus($channel, $loop, $log, $relay);
$node = str_repeat((string) $index, 16);
$target = str_repeat('2', 16);

$relay->listen($node, static function (array $body) use ($directory): ?array {
    if (isset($body['hold'])) {
        touch($directory.'/call-arrived');

        return null;
    }

    return isset($body['large_reply']) ? ['data' => str_repeat('x', 1_000_000)] : $body;
});
$log->ready()->then(static function () use ($channel, $index, $directory): void {
    atomicTestWrite($directory.'/index-'.$index, (string) getmypid());
    touch($directory.'/pid-'.getmypid());
    $channel->send(['type' => 'ready', 'address' => 'test']);
});
$loop->addPeriodicTimer(0.01, static function () use ($index, $directory, $relay, $target, $loop): void {
    if (is_file($directory.'/exit')) {
        $loop->stop();

        return;
    }
    if ($index !== 1) {
        return;
    }
    $requests = [
        'oversize' => fn () => ['data' => str_repeat('x', 1_000_000)],
        'oversize-reply' => fn () => ['large_reply' => true],
        'hold' => fn () => ['hold' => true],
    ];
    foreach ($requests as $file => $request) {
        if (is_file($directory.'/'.$file) && unlink($directory.'/'.$file)) {
            $relay->send($target, $request(), $file === 'hold' ? 20 : 0.25)->then(static function ($result) use ($directory, $file): void {
                atomicTestWrite($directory.'/'.$file.'-result', json_encode($result, JSON_THROW_ON_ERROR));
            });
        }
    }
});
$loop->addSignal(SIGTERM, static function () use ($index, $directory, $bus, $relay, $target): void {
    if ($index === 1) {
        $bus->publish([new Event('news', 'draining')])->then(static function ($result) use ($directory): void {
            atomicTestWrite($directory.'/drain-publish', json_encode($result, JSON_THROW_ON_ERROR));
        });
        $relay->send($target, ['draining' => true], 2)->then(static function ($result) use ($directory): void {
            atomicTestWrite($directory.'/drain-relay', json_encode($result, JSON_THROW_ON_ERROR));
        });
    }
});
$channel->onClose($loop->stop(...));
$loop->run();
