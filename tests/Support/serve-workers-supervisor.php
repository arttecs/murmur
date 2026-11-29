<?php

use Arttecs\Murmur\Server\Process\BatchLog;
use Arttecs\Murmur\Server\Process\Sequencer;
use Arttecs\Murmur\Server\Process\Supervisor;
use Arttecs\Murmur\Server\Process\WorkerOutput;
use Arttecs\Murmur\Server\Process\WorkerProtocol;
use React\EventLoop\Loop;

require dirname(__DIR__, 2).'/vendor/autoload.php';

$port = (int) $argv[1];
$peer = getenv('MURMUR_TEST_PROTOCOL_PEERS');
$script = $peer ? 'serve-workers-protocol-peer.php' : 'serve-workers-artisan.php';
$command = escapeshellarg(PHP_BINARY).' '.escapeshellarg(__DIR__.'/'.$script)." murmur:serve --port={$port}";
$report = static fn (string $message) => fwrite(STDOUT, $message.PHP_EOL);

$stall = getenv('MURMUR_TEST_STALL_SECONDS');
$whisperAdmission = getenv('MURMUR_TEST_WHISPER_ADMISSION');
$sequencer = $whisperAdmission
    ? new class(new BatchLog(100), 100, 1_048_576, whisperBytes: 32_768) extends Sequencer
    {
        /** Simulate refusal or a missing reply at the supervisor boundary. */
        protected function receiveWhisper(string $worker, string $request, WorkerOutput $output, array $message): void
        {
            if (getenv('MURMUR_TEST_WHISPER_ADMISSION') === 'refuse') {
                parent::receiveWhisper($worker, $request, $output, ['deadline' => 0] + $message);
            }
        }
    }
: ($stall
? new Sequencer(new BatchLog(100), 100, WorkerProtocol::frameLimit(65536, 100, 50, 2048, 100, 4096), (float) $stall)
: null);
if ($sequencer !== null) {
    $command .= ' --internal-memory=100';
}

exit((new Supervisor(
    Loop::get(),
    2,
    $peer ? 4.0 : 0.2,
    $command,
    static fn () => $report('Both workers ready'),
    $report,
    $report,
    '127.0.0.1:'.$port,
    readyTimeout: $sequencer === null ? 1.5 : 10,
    outageTimeout: (float) ($argv[2] ?? 5),
    sequencer: $sequencer,
))->run());
