<?php

use Arttecs\Murmur\Server\Log\MemoryEventLog;
use Arttecs\Murmur\Server\Process\Sequencer;
use Arttecs\Murmur\Server\Process\Supervisor;
use Arttecs\Murmur\Server\Process\WorkerProtocol;
use React\EventLoop\Loop;

require dirname(__DIR__, 2).'/vendor/autoload.php';

$port = (int) $argv[1];
$command = escapeshellarg(PHP_BINARY).' '.escapeshellarg(__DIR__.'/serve-workers-artisan.php')." murmur:serve --port={$port}";
$report = static fn (string $message) => fwrite(STDOUT, $message.PHP_EOL);

$pending = getenv('MURMUR_TEST_PENDING_BYTES');
$sequencer = $pending
    ? new Sequencer(new MemoryEventLog(100), 100, WorkerProtocol::frameLimit(65536, 32768), (int) $pending)
    : null;
if ($sequencer !== null) {
    $command .= ' --internal-memory=100';
}

exit((new Supervisor(
    Loop::get(),
    2,
    0.2,
    $command,
    static fn () => $report('Both workers ready'),
    $report,
    $report,
    '127.0.0.1:'.$port,
    readyTimeout: $sequencer === null ? 1.5 : 10,
    outageTimeout: (float) ($argv[2] ?? 5),
    sequencer: $sequencer,
))->run());
