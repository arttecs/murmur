<?php

use Arttecs\Murmur\Server\Auth\TokenIssuer;
use Arttecs\Murmur\Tests\Support\SseReader;
use React\Http\Browser;
use Symfony\Component\Process\Process;

use function React\Async\await;

beforeEach(function () {
    $this->directory = sys_get_temp_dir().'/murmur-workers-'.bin2hex(random_bytes(8));
    mkdir($this->directory);

    $this->listener = stream_socket_server('tcp://127.0.0.1:0');
    $this->port = (int) substr(strrchr(stream_socket_get_name($this->listener, false), ':'), 1);
});

afterEach(function () {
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
    $socket = stream_socket_client("tcp://127.0.0.1:{$port}", timeout: 1);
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

it('refuses a custom driver returning a memory event log', function () {
    $this->supervisor = startServeWorkers($this->directory, $this->port, env: ['MURMUR_DRIVER' => 'memory-test']);
    waitForServeWorkers(fn () => ! $this->supervisor->isRunning());
    expect($this->supervisor->getExitCode())->toBe(1);
    expect($this->supervisor->getOutput())->toContain('The configured driver uses an in-memory event log');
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
