<?php

use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\Log\MemoryEventLog;
use Arttecs\Murmur\Server\Log\RedisEventLog;
use Arttecs\Murmur\Server\Server;
use Arttecs\Murmur\Server\ServerConfig;
use Arttecs\Murmur\Tests\Support\SlowReplayLog;
use React\EventLoop\Loop;

use function React\Async\await;

require dirname(__DIR__, 2).'/vendor/autoload.php';

$loop = Loop::get();
$config = new ServerConfig(secret: $argv[2], host: '127.0.0.1', port: (int) $argv[1], heartbeatSeconds: (float) ($argv[4] ?? 20), publicOrigin: $argv[3] ?? null, presenceLeaveGraceSeconds: 0.35, clientEvents: ! isset($argv[6]));
$log = match (true) {
    isset($argv[6]) => new RedisEventLog($argv[6], 'test'),
    isset($argv[5]) => new SlowReplayLog((float) $argv[5]),
    default => new MemoryEventLog,
};
$server = new Server($config, $log, $loop);

if (extension_loaded('pcntl')) {
    $loop->addSignal(SIGTERM, static fn () => $server->shutdown()->then($loop->stop(...)));
}

try {
    await($server->listen());

    if ($log instanceof SlowReplayLog) {
        $log->append(new Event('other', 'published-before-attach'));
    }

    fwrite(STDOUT, $server->address().PHP_EOL);
    $loop->run();
} finally {
    $server->close();
}
