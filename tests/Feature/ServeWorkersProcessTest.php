<?php

use Arttecs\Murmur\Server\Auth\Signature;
use Arttecs\Murmur\Server\Auth\TokenIssuer;
use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Tests\Support\SseReader;
use React\Http\Browser;
use React\Promise\PromiseInterface;
use Symfony\Component\Process\Process;

use function React\Async\await;
use function React\Promise\all;

beforeEach(function () {
    $this->directory = sys_get_temp_dir().'/murmur-workers-'.bin2hex(random_bytes(8));
    mkdir($this->directory);

    $this->listener = stream_socket_server('tcp://127.0.0.1:0');
    $this->port = (int) substr(strrchr(stream_socket_get_name($this->listener, false), ':'), 1);
});

afterEach(function () {
    SseReader::closeAll();
    if (isset($this->supervisor)) {
        $this->supervisor->stop(2, SIGTERM);
    }

    if (isset($this->directory)) {
        foreach ([...serveWorkerPids($this->directory), ...($this->grandchildren ?? [])] as $pid) {
            if (serveWorkerAlive($pid)) {
                posix_kill($pid, SIGKILL);
            }
        }

        $entries = new RecursiveIteratorIterator(
            new RecursiveDirectoryIterator($this->directory, FilesystemIterator::SKIP_DOTS),
            RecursiveIteratorIterator::CHILD_FIRST,
        );
        foreach ($entries as $entry) {
            $entry->isDir() && ! $entry->isLink() ? rmdir($entry->getPathname()) : unlink($entry->getPathname());
        }

        rmdir($this->directory);
    }

    if (isset($this->listener) && is_resource($this->listener)) {
        fclose($this->listener);
    }
});

function startServeWorkers(string $directory, int $port, ?string $workers = '2', array $env = [], array $options = [], bool $shortDeadlines = false): Process
{
    $arguments = [PHP_BINARY, __DIR__.'/../Support/serve-workers-artisan.php', 'murmur:serve', "--port={$port}"];
    if ($workers !== null) {
        $arguments[] = "--workers={$workers}";
    }

    if ($shortDeadlines) {
        $arguments = [PHP_BINARY, __DIR__.'/../Support/serve-workers-supervisor.php', (string) $port];
    }

    $process = new Process([...$arguments, ...$options], env: $env + [
        'MURMUR_TEST_WORKERS' => $directory,
        'MURMUR_DRIVER' => 'process-test',
        'MURMUR_SECRET' => 'test-secret-with-at-least-32-bytes',
        'MURMUR_WORKERS' => '1',
        'MURMUR_LIVE_SUBSCRIPTIONS' => 'false',
        'MURMUR_SHUTDOWN_GRACE' => '0.2',
        'MURMUR_SHUTDOWN_SPREAD' => '0',
        'TMPDIR' => $directory,
    ]);
    $process->start();

    return $process;
}

function waitForServeWorkers(callable $condition, ?Process $process = null): void
{
    $deadline = microtime(true) + 12;
    do {
        if ($condition()) {
            return;
        }
        if ($process !== null && ! $process->isRunning()) {
            break;
        }

        usleep(20_000);
    } while (microtime(true) < $deadline);

    throw new RuntimeException('Murmur server workers did not reach the expected state. '.$process?->getOutput().$process?->getErrorOutput());
}

function serveWorkerPids(string $directory, string $prefix = 'pid-'): array
{
    return array_map(static fn (string $path): int => (int) substr(basename($path), strlen($prefix)), glob($directory.'/'.$prefix.'*'));
}

function serveWorkerAlive(int $pid): bool
{
    if ($pid < 1 || ! posix_kill($pid, 0)) {
        return false;
    }

    if (PHP_OS_FAMILY === 'Linux') {
        $stat = @file_get_contents("/proc/{$pid}/stat");

        return $stat !== false && substr($stat, strrpos($stat, ')') + 2, 1) !== 'Z';
    }

    $status = new Process(['ps', '-o', 'stat=', '-p', (string) $pid]);
    $status->run();
    $state = trim($status->getOutput());

    return $state !== '' && ! str_starts_with($state, 'Z');
}

function requestServeWorker(int $port): string
{
    $socket = @stream_socket_client("tcp://127.0.0.1:{$port}", timeout: 1);
    if ($socket === false) {
        return '';
    }

    stream_set_timeout($socket, 1);
    fwrite($socket, "GET /ready HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    $response = stream_get_contents($socket);
    fclose($socket);

    return $response;
}

it('uses the single server path when the option overrides the configured worker count', function () {
    fclose($this->listener);
    $this->supervisor = startServeWorkers($this->directory, $this->port, '1', ['MURMUR_WORKERS' => '2']);
    waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), 'Murmur is listening on'), $this->supervisor);
    expect(serveWorkerPids($this->directory))->toBe([$this->supervisor->getPid()]);
    expect($this->supervisor->getOutput())->not->toContain('(1 workers)');
    expect(requestServeWorker($this->port))->toContain('200 OK');
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('starts two server workers from the environment and reaps them on SIGTERM', function () {
    fclose($this->listener);
    $this->supervisor = startServeWorkers($this->directory, $this->port, null, ['MURMUR_WORKERS' => '2', 'MURMUR_SHUTDOWN_GRACE' => '5', 'MURMUR_NODE' => 'invalid node'], options: ['--env=murmur-testing']);
    waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), '(2 workers)'), $this->supervisor);
    $children = serveWorkerPids($this->directory);
    expect($children)->toHaveCount(2);
    expect(substr_count($this->supervisor->getOutput(), 'Murmur is listening on'))->toBe(1);
    if (! extension_loaded('uv') && ! extension_loaded('ev') && ! extension_loaded('event')) {
        expect(substr_count($this->supervisor->getOutput(), 'limits connections to about 1000 sockets'))->toBe(1);
    }
    expect(requestServeWorker($this->port))->toContain('200 OK');

    foreach ($children as $pid) {
        expect(file_get_contents($this->directory.'/env-'.$pid))->toBe('murmur-testing');
    }

    $started = microtime(true);
    $this->supervisor->signal(SIGTERM);
    waitForServeWorkers(fn () => ! $this->supervisor->isRunning());
    expect(microtime(true) - $started)->toBeLessThan(3);
    expect($this->supervisor->getExitCode())->toBe(0);
    expect(array_filter($children, serveWorkerAlive(...)))->toBe([]);
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('distributes connections on the same port across both workers', function () {
    fclose($this->listener);
    $this->supervisor = startServeWorkers($this->directory, $this->port);
    waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), '(2 workers)'), $this->supervisor);
    waitForServeWorkers(function () {
        expect(requestServeWorker($this->port))->toContain('200 OK');

        return count(serveWorkerPids($this->directory, 'served-')) === 2;
    });
    expect(serveWorkerPids($this->directory, 'served-'))->toBe(serveWorkerPids($this->directory));
})->skip(PHP_OS_FAMILY !== 'Linux' || ! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('fails startup when the port is already taken', function () {
    $this->supervisor = startServeWorkers($this->directory, $this->port);
    waitForServeWorkers(fn () => ! $this->supervisor->isRunning());
    expect($this->supervisor->getExitCode())->toBe(1);
    expect($this->supervisor->getOutput())->toMatch('/Address (?:already )?in use/')->not->toContain('Murmur is listening on');
    expect(serveWorkerPids($this->directory))->toBe([]);
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('restarts a killed worker and serves even if the restart logger throws', function () {
    fclose($this->listener);
    $this->supervisor = startServeWorkers($this->directory, $this->port, env: [
        'MURMUR_LOG_CHANNEL' => 'throwing-test',
    ]);
    waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), '(2 workers)'), $this->supervisor);
    [$victim, $sibling] = serveWorkerPids($this->directory);
    posix_kill($victim, SIGKILL);

    waitForServeWorkers(fn () => count(serveWorkerPids($this->directory)) === 3, $this->supervisor);
    $replacement = array_values(array_diff(serveWorkerPids($this->directory), [$victim, $sibling]))[0];
    expect($this->supervisor->getErrorOutput())->toContain('Restarting in 1s');
    expect(serveWorkerAlive($sibling))->toBeTrue();
    expect(serveWorkerAlive($victim))->toBeFalse();

    posix_kill($sibling, SIGKILL);
    waitForServeWorkers(function () use ($replacement) {
        return @requestServeWorker($this->port) !== '' && is_file($this->directory.'/served-'.$replacement);
    }, $this->supervisor);
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('shuts down server workers after the supervisor is killed', function () {
    fclose($this->listener);
    $file = $this->directory.'/metrics';
    $this->supervisor = startServeWorkers($this->directory, $this->port, env: [
        'MURMUR_METRICS_STORE' => 'fake',
        'MURMUR_TEST_METRICS_FILE' => $file,
    ]);
    waitForServeWorkers(fn () => is_file($file) && count(array_unique(array_column(metricsTrace($file, 'saved'), 'pid'))) === 2, $this->supervisor);
    waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), '(2 workers)'), $this->supervisor);
    $children = serveWorkerPids($this->directory);
    expect($children)->toHaveCount(2);
    $writers = array_unique(array_column(metricsTrace($file, 'saved'), 'pid'));
    $this->grandchildren = $writers;
    if (PHP_OS_FAMILY === 'Linux') {
        $channelPipes = [];
        foreach ($children as $pid) {
            foreach ([3, 4] as $fd) {
                $pipe = readlink("/proc/{$pid}/fd/{$fd}");
                expect($pipe)->toStartWith('pipe:[');
                $channelPipes[] = $pipe;
            }
        }

        foreach ($writers as $pid) {
            foreach (glob("/proc/{$pid}/fd/*") as $fd) {
                expect($channelPipes)->not->toContain(@readlink($fd));
            }
        }
    }

    $this->supervisor->signal(SIGKILL);
    $children = [...$children, ...$writers];

    waitForServeWorkers(fn () => ! $this->supervisor->isRunning() && array_filter($children, serveWorkerAlive(...)) === []);
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('records metrics under a distinct node name for each server worker', function () {
    fclose($this->listener);
    $file = $this->directory.'/metrics';
    $this->supervisor = startServeWorkers($this->directory, $this->port, env: [
        'MURMUR_METRICS_STORE' => 'fake',
        'MURMUR_TEST_METRICS_FILE' => $file,
        'MURMUR_NODE' => 'edge',
    ]);
    waitForServeWorkers(function () use ($file) {
        $entries = is_file($file) ? metricsTrace($file, 'saved') : [];
        $nodes = array_column($entries, 'node');

        return in_array('edge:1', $nodes, true) && in_array('edge:2', $nodes, true);
    }, $this->supervisor);
    $pids = array_unique(array_column(metricsTrace($file, 'saved'), 'pid'));
    expect($pids)->toHaveCount(2);
    $this->supervisor->signal(SIGTERM);
    waitForServeWorkers(fn () => ! $this->supervisor->isRunning());
    expect(array_filter($pids, serveWorkerAlive(...)))->toBe([]);
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('fails supervised startup when Redis is unreachable', function () {
    $redis = stream_socket_server('tcp://127.0.0.1:0');
    $address = stream_socket_get_name($redis, false);
    fclose($redis);
    fclose($this->listener);

    $this->supervisor = startServeWorkers($this->directory, $this->port, env: [
        'MURMUR_DRIVER' => 'redis',
        'MURMUR_REDIS_URL' => 'redis://'.$address,
        'MURMUR_REDIS_QUERY_TIMEOUT' => '0.2',
    ], shortDeadlines: true);
    waitForServeWorkers(fn () => ! $this->supervisor->isRunning());
    expect($this->supervisor->getExitCode())->toBe(1);
    expect($this->supervisor->getOutput())->toContain('exited during startup', 'readiness deadline expired');
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('refuses a second supervisor on the same address before launching children', function () {
    fclose($this->listener);
    $this->supervisor = startServeWorkers($this->directory, $this->port);
    waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), '(2 workers)'), $this->supervisor);
    $children = serveWorkerPids($this->directory);

    $second = startServeWorkers($this->directory, $this->port);
    try {
        waitForServeWorkers(fn () => ! $second->isRunning());
        expect($second->getExitCode())->toBe(1);
        expect($second->getOutput())->toContain('Another Murmur supervisor holds the lock');
        expect(serveWorkerPids($this->directory))->toBe($children);
    } finally {
        $second->stop(1, SIGTERM);
    }
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('stops a healthy sibling when only one initial worker fails', function () {
    fclose($this->listener);
    $this->supervisor = startServeWorkers($this->directory, $this->port, env: ['MURMUR_TEST_FAIL_SECOND' => '1']);
    waitForServeWorkers(fn () => @requestServeWorker($this->port) !== '', $this->supervisor);
    $healthy = (int) file_get_contents($this->directory.'/index-1');
    expect(serveWorkerAlive($healthy))->toBeTrue();

    touch($this->directory.'/fail-second');
    waitForServeWorkers(fn () => ! $this->supervisor->isRunning());
    expect($this->supervisor->getExitCode())->toBe(1);
    expect($this->supervisor->getOutput())->toContain('worker 2 exited during startup')->not->toContain('(2 workers)');
    expect(serveWorkerAlive($healthy))->toBeFalse();
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('kills a hung initial worker at its readiness deadline', function () {
    fclose($this->listener);
    touch($this->directory.'/hang-2');
    $this->supervisor = startServeWorkers($this->directory, $this->port, shortDeadlines: true);
    waitForServeWorkers(fn () => is_file($this->directory.'/index-2'), $this->supervisor);
    $hung = (int) file_get_contents($this->directory.'/index-2');
    expect(serveWorkerAlive($hung))->toBeTrue();

    waitForServeWorkers(fn () => ! $this->supervisor->isRunning());
    expect($this->supervisor->getExitCode())->toBe(1);
    expect($this->supervisor->getOutput())->toContain('worker 2 exited during startup (readiness deadline expired)');
    expect(serveWorkerAlive($hung))->toBeFalse();
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('retries workers that hang after restart and fails after a sustained outage', function () {
    fclose($this->listener);
    $this->supervisor = startServeWorkers($this->directory, $this->port, shortDeadlines: true);
    waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), 'Both workers ready'), $this->supervisor);
    touch($this->directory.'/hang-all');
    foreach (serveWorkerPids($this->directory) as $pid) {
        posix_kill($pid, SIGKILL);
    }

    waitForServeWorkers(fn () => ! $this->supervisor->isRunning());
    expect($this->supervisor->getExitCode())->toBe(1);
    expect($this->supervisor->getOutput())->toContain(
        'stopped (readiness deadline expired). Restarting in 2s.',
        'No Murmur server worker has been ready for 5 seconds.',
    );
    expect(array_filter(serveWorkerPids($this->directory), serveWorkerAlive(...)))->toBe([]);
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('keeps running after every worker is replaced within the outage window', function () {
    fclose($this->listener);
    $this->supervisor = startServeWorkers($this->directory, $this->port, options: ['3'], shortDeadlines: true);
    waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), 'Both workers ready'), $this->supervisor);
    $killed = serveWorkerPids($this->directory);
    foreach ($killed as $pid) {
        posix_kill($pid, SIGKILL);
    }

    waitForServeWorkers(fn () => count(array_filter(array_diff(serveWorkerPids($this->directory), $killed), serveWorkerAlive(...))) === 2
        && @requestServeWorker($this->port) !== '', $this->supervisor);
    usleep(3_500_000);

    expect($this->supervisor->isRunning())->toBeTrue();
    expect($this->supervisor->getOutput())->not->toContain('No Murmur server worker has been ready');
    $this->supervisor->signal(SIGTERM);
    waitForServeWorkers(fn () => ! $this->supervisor->isRunning());
    expect($this->supervisor->getExitCode())->toBe(0);
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('treats an empty worker count as one', function (?string $option, array $env) {
    fclose($this->listener);
    $this->supervisor = startServeWorkers($this->directory, $this->port, $option, $env);
    waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), 'Murmur is listening on'), $this->supervisor);
    expect(serveWorkerPids($this->directory))->toBe([$this->supervisor->getPid()]);
})->with([
    'empty option' => ['', ['MURMUR_WORKERS' => '2']],
    'empty environment variable' => [null, ['MURMUR_WORKERS' => '']],
])->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('supervises a custom driver returning a memory event log', function () {
    fclose($this->listener);
    $this->supervisor = startServeWorkers($this->directory, $this->port, env: [
        'MURMUR_DRIVER' => 'memory-test',
        'MURMUR_LIVE_SUBSCRIPTIONS' => 'true',
    ]);
    waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), '(2 workers)'), $this->supervisor);
    expect(requestServeWorker($this->port))->toContain('200 OK');
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

/** Start two real HTTP workers with explicitly addressable test ports. */
function startMemoryServeWorkers(string $directory, int $port, array $env = [], bool $testSupervisor = false): array
{
    $listener = stream_socket_server('tcp://127.0.0.1:0');
    $second = (int) substr(strrchr(stream_socket_get_name($listener, false), ':'), 1);
    fclose($listener);
    $process = startServeWorkers($directory, $port, env: $env + [
        'MURMUR_DRIVER' => 'http',
        'MURMUR_LIVE_SUBSCRIPTIONS' => 'true',
        'MURMUR_TEST_SECOND_PORT' => (string) $second,
        'MURMUR_MAX_BUFFER_BYTES' => '2097152',
    ], shortDeadlines: $testSupervisor);

    return [$process, $second];
}

/** Send a signed publish without waiting, so tests can run multiple publishers concurrently. */
function publishToServeWorker(int $port, array $event): PromiseInterface
{
    $body = json_encode($event, JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE);
    $time = time();

    return (new Browser)->withRejectErrorResponse(false)->withTimeout(9)->post("http://127.0.0.1:{$port}/publish", [
        'X-Murmur-Timestamp' => (string) $time,
        'X-Murmur-Signature' => Signature::sign('test-secret-with-at-least-32-bytes', $time, $body),
    ], $body);
}

/** Open an SSE stream on a particular worker. */
function streamFromServeWorker(int $port, ?string $after = null): SseReader
{
    return SseReader::open("http://127.0.0.1:{$port}/sse?topics=news,sports", $after === null ? [] : ['Last-Event-ID' => $after]);
}

it('sequences concurrent publishes on both workers and replays their shared history after restart', function () {
    fclose($this->listener);
    [$this->supervisor, $second] = startMemoryServeWorkers($this->directory, $this->port, ['MURMUR_MAX_PAYLOAD_BYTES' => '120000']);
    waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), '(2 workers)'), $this->supervisor);

    $left = streamFromServeWorker($this->port);
    $right = streamFromServeWorker($second);
    $connection = null;
    $left->start(onConnected: function (array $frame) use (&$connection): void {
        $connection = json_decode($frame['data'], true);
    });
    $right->start();

    $invalid = await(publishToServeWorker($second, ['topics' => ['news', 'invalid topic'], 'event' => 'invalid']));
    expect($invalid->getStatusCode())->toBe(422)
        ->and($invalid->getHeaderLine('X-Murmur-Publish-Topics'))->toBe('100');
    $oversized = await(publishToServeWorker($second, ['topic' => 'news', 'event' => 'invalid', 'data' => str_repeat('x', 120_000)]));
    expect($oversized->getStatusCode())->toBe(413)
        ->and($oversized->getHeaderLine('Connection'))->toBe('close');

    $batch = await(publishToServeWorker($second, [
        'topics' => ['news', 'sports'],
        'event' => 'batch',
        'data' => (object) ['0' => str_repeat('x', 70_000)],
        'except' => $connection['connection_id'],
    ]));
    expect($batch->getStatusCode())->toBe(202);
    $batchIds = json_decode((string) $batch->getBody(), true)['ids'];
    $first = $right->next();
    expect([$first['id'], $right->next()['id']])->toBe($batchIds)
        ->and($first['data'])->toContain('"0"');

    $requests = [];
    foreach (range(1, 8) as $index) {
        $requests[] = publishToServeWorker($index % 2 === 0 ? $second : $this->port, ['topic' => 'news', 'event' => 'concurrent', 'data' => $index]);
    }
    $responses = await(all($requests));
    $ids = [];
    foreach ($responses as $response) {
        expect($response->getStatusCode())->toBe(202);
        $ids[] = json_decode((string) $response->getBody(), true)['id'];
    }

    usort($ids, fn (string $a, string $b) => EventId::tryParse($a)->compare(EventId::tryParse($b)));
    expect(array_unique($ids))->toBe($ids);
    foreach ($ids as $id) {
        expect($left->next()['id'])->toBe($id)
            ->and($right->next()['id'])->toBe($id);
    }

    $right->close();
    $cross = streamFromServeWorker($this->port, $batchIds[1]);
    $cross->start(replaying: true);
    foreach ($ids as $id) {
        expect($cross->next()['id'])->toBe($id);
    }
    $cross->attached();

    $oldPid = (int) file_get_contents($this->directory.'/index-2');
    posix_kill($oldPid, SIGKILL);
    waitForServeWorkers(fn () => (int) file_get_contents($this->directory.'/index-2') !== $oldPid && str_contains(requestServeWorker($second), '200 OK'), $this->supervisor);
    $replacement = streamFromServeWorker($second, $batchIds[0]);
    $replacement->start(replaying: true);
    foreach ([$batchIds[1], ...$ids] as $id) {
        expect($replacement->next()['id'])->toBe($id);
    }
    $replacement->attached();
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('uses the application relay when configured and otherwise routes to the connection owner', function (bool $applicationRelay) {
    fclose($this->listener);
    [$this->supervisor, $second] = startMemoryServeWorkers($this->directory, $this->port, [
        'MURMUR_TEST_APPLICATION_RELAY' => $applicationRelay ? '1' : '0',
    ]);
    waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), '(2 workers)'), $this->supervisor);

    $reader = streamFromServeWorker($this->port);
    $control = null;
    $reader->start(onConnected: function (array $frame) use (&$control): void {
        $control = json_decode($frame['data'], true)['control'];
    });
    $response = await((new Browser)->withRejectErrorResponse(false)->post("http://127.0.0.1:{$second}/sse/subscriptions", [
        'Authorization' => 'Bearer '.$control,
    ], '{"rev":1,"topics":["updates"]}'));
    if ($applicationRelay) {
        expect($response->getStatusCode())->toBe(404);

        return;
    }

    expect($response->getStatusCode())->toBe(200)
        ->and(json_decode((string) $response->getBody(), true)['topics'])->toBe(['updates']);

    $publish = await(publishToServeWorker($second, ['topic' => 'updates', 'event' => 'relayed']));
    $id = json_decode((string) $publish->getBody(), true)['id'];
    expect($reader->next())->toMatchArray(['event' => 'relayed', 'id' => $id]);
})->with(['channel relay' => [false], 'application relay' => [true]])->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('expires an unacknowledged publish without appending it after the supervisor resumes', function () {
    fclose($this->listener);
    [$this->supervisor, $second] = startMemoryServeWorkers($this->directory, $this->port, ['MURMUR_REQUEST_TIMEOUT' => '1']);
    waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), '(2 workers)'), $this->supervisor);
    $readers = [streamFromServeWorker($this->port), streamFromServeWorker($second)];
    foreach ($readers as $reader) {
        $reader->start();
    }

    $pid = $this->supervisor->getPid();
    posix_kill($pid, SIGSTOP);
    try {
        $publish = publishToServeWorker($this->port, ['topic' => 'news', 'event' => 'expired']);
        $reconnect = streamFromServeWorker($second, '999999999999999999-0');
        $reconnect->start(replaying: true);
        expect(fn () => $reconnect->next(6))->toThrow(RuntimeException::class, 'stream closed');
        expect(await($publish)->getStatusCode())->toBe(504);
    } finally {
        posix_kill($pid, SIGCONT);
    }

    expect(await(publishToServeWorker($this->port, ['topic' => 'news', 'event' => 'sentinel']))->getStatusCode())->toBe(202);
    foreach ($readers as $reader) {
        expect($reader->next()['event'])->toBe('sentinel');
    }
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('restarts a worker that stops draining its channel', function () {
    fclose($this->listener);
    [$this->supervisor, $second] = startMemoryServeWorkers($this->directory, $this->port, [
        'MURMUR_TEST_STALL_SECONDS' => '1.5',
    ], testSupervisor: true);
    waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), 'Both workers ready'), $this->supervisor);
    $oldPid = (int) file_get_contents($this->directory.'/index-2');
    posix_kill($oldPid, SIGSTOP);

    $ids = [];
    try {
        foreach (range(1, 12) as $index) {
            $response = await(publishToServeWorker($this->port, ['topic' => 'news', 'event' => 'retained', 'data' => str_repeat('x', 55_000)]));
            expect($response->getStatusCode())->toBe(202);
            $ids[] = json_decode((string) $response->getBody(), true)['id'];
        }
        waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), 'worker channel stopped making progress'), $this->supervisor);
        waitForServeWorkers(fn () => (int) file_get_contents($this->directory.'/index-2') !== $oldPid && str_contains(requestServeWorker($second), '200 OK'), $this->supervisor);
    } catch (Throwable $error) {
        throw new RuntimeException($error->getMessage().' '.$this->supervisor->getOutput().$this->supervisor->getErrorOutput(), previous: $error);
    } finally {
        if (serveWorkerAlive($oldPid)) {
            posix_kill($oldPid, SIGCONT);
        }
    }

    $reader = streamFromServeWorker($second, $ids[0]);
    $reader->start(replaying: true);
    foreach (array_slice($ids, 1) as $id) {
        expect($reader->next())->toMatchArray(['id' => $id, 'event' => 'retained']);
    }
    $reader->attached();
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('catches up a backpressured replacement during concurrent live publishes without loss or duplicates', function () {
    fclose($this->listener);
    [$this->supervisor, $second] = startMemoryServeWorkers($this->directory, $this->port);
    waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), '(2 workers)'), $this->supervisor);

    $event = ['topic' => 'news', 'event' => 'retained', 'data' => str_repeat('x', 50_000)];
    $ids = [];
    foreach (range(1, 8) as $index) {
        $response = await(publishToServeWorker($this->port, $event));
        expect($response->getStatusCode())->toBe(202);
        $ids[] = json_decode((string) $response->getBody(), true)['id'];
    }

    $indexFile = $this->directory.'/index-2';
    $oldPid = (int) file_get_contents($indexFile);
    $stopFile = $this->directory.'/stop-before-bootstrap';
    touch($stopFile);
    posix_kill($oldPid, SIGKILL);
    waitForServeWorkers(fn () => (int) file_get_contents($indexFile) !== $oldPid && ! file_exists($stopFile), $this->supervisor);
    $newPid = (int) file_get_contents($indexFile);

    try {
        foreach (range(1, 4) as $index) {
            $response = await(publishToServeWorker($this->port, $event));
            expect($response->getStatusCode())->toBe(202);
            $ids[] = json_decode((string) $response->getBody(), true)['id'];
        }
    } finally {
        posix_kill($newPid, SIGCONT);
    }

    waitForServeWorkers(fn () => str_contains(requestServeWorker($second), '200 OK'), $this->supervisor);
    $reader = streamFromServeWorker($second, $ids[0]);
    $reader->start(replaying: true);
    foreach (array_slice($ids, 1) as $id) {
        expect($reader->next())->toMatchArray(['id' => $id, 'event' => 'retained']);
    }
    $reader->attached();
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('delivers whispers across Redis workers sharing a listening port', function () {
    [$redis, $key, $url] = redisStream();
    fclose($this->listener);
    $this->supervisor = startServeWorkers($this->directory, $this->port, env: [
        'MURMUR_DRIVER' => 'redis',
        'MURMUR_REDIS_URL' => $url,
        'MURMUR_REDIS_STREAM' => $key,
        'MURMUR_REDIS_RELAY_PREFIX' => $key,
        'MURMUR_PRESENCE' => 'false',
        'MURMUR_LIVE_SUBSCRIPTIONS' => 'true',
        'MURMUR_CLIENT_EVENTS' => 'true',
    ]);
    waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), '(2 workers)'), $this->supervisor);
    $address = 'http://127.0.0.1:'.$this->port;
    $topic = 'private-room';
    $token = (new TokenIssuer('test-secret-with-at-least-32-bytes'))->issue([$topic], 60);
    $streams = [];
    try {
        for ($attempt = 0; $attempt < 40 && count($streams) < 2; $attempt++) {
            $reader = SseReader::open($address.'/sse?topics='.$topic.'&token='.rawurlencode($token));
            $reader->next();
            $control = json_decode($reader->next()['data'], true)['control'];
            $reader->attached();
            [, $node] = explode('.', $control);
            if (isset($streams[$node])) {
                $reader->close();
            } else {
                $streams[$node] = [$reader, $control];
            }
        }
        expect($streams)->toHaveCount(2);
        waitForServeWorkers(fn () => (int) await($redis->pubsub('NUMSUB', $key.':whisper'))[1] === 2, $this->supervisor);
        [[, $control], [$receiver]] = array_values($streams);
        $response = await((new Browser)->withRejectErrorResponse(false)->post($address.'/sse/whisper', [
            'Authorization' => 'Bearer '.$control,
        ], '{"topic":"private-room","event":"client-typing","data":true}'));

        expect($response->getStatusCode())->toBe(202)
            ->and($receiver->next())->toMatchArray(['event' => 'client-typing', 'id' => null]);
    } finally {
        foreach ($streams as [$reader]) {
            $reader->close();
        }
    }
})->skip(PHP_OS_FAMILY !== 'Linux' || ! extension_loaded('pcntl') || ! extension_loaded('posix'));
