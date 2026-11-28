<?php

use Arttecs\Murmur\Server\Process\Supervisor;
use React\EventLoop\Loop;

require dirname(__DIR__, 2).'/vendor/autoload.php';

$port = (int) $argv[1];
$command = escapeshellarg(PHP_BINARY).' '.escapeshellarg(__DIR__.'/serve-workers-artisan.php')." murmur:serve --port={$port}";
$report = static fn (string $message) => fwrite(STDOUT, $message.PHP_EOL);

exit((new Supervisor(
    Loop::get(),
    2,
    0.2,
    $command,
    static fn () => $report('Both workers ready'),
    $report,
    $report,
    '127.0.0.1:'.$port,
    readyTimeout: 1.5,
    outageTimeout: (float) ($argv[2] ?? 5),
))->run());
