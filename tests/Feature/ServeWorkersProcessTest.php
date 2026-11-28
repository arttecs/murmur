<?php

use Symfony\Component\Process\Process;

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
        foreach (serveWorkerPids($this->directory) as $pid) {
            if (serveWorkerAlive($pid)) {
                posix_kill($pid, SIGKILL);
            }
        }

        foreach (glob($this->directory.'/*') as $file) {
            unlink($file);
        }

        rmdir($this->directory);
    }

    if (isset($this->listener) && is_resource($this->listener)) {
        fclose($this->listener);
    }
});

function startServeWorkers(string $directory, int $port, ?string $workers = '2', array $env = []): Process
{
    $arguments = [PHP_BINARY, __DIR__.'/../Support/serve-workers-artisan.php', 'murmur:serve', "--port={$port}"];
    if ($workers !== null) {
        $arguments[] = "--workers={$workers}";
    }

    $process = new Process($arguments, env: $env + [
        'MURMUR_TEST_WORKERS' => $directory,
        'MURMUR_DRIVER' => 'process-test',
        'MURMUR_SECRET' => 'test-secret-with-at-least-32-bytes',
        'MURMUR_WORKERS' => '1',
        'MURMUR_LIVE_SUBSCRIPTIONS' => 'false',
        'MURMUR_SHUTDOWN_GRACE' => '0.2',
        'MURMUR_SHUTDOWN_SPREAD' => '0',
    ]);
    $process->start();

    return $process;
}

function waitForServeWorkers(callable $condition, ?Process $process = null): void
{
    $deadline = microtime(true) + 8;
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
    if (! posix_kill($pid, 0)) {
        return false;
    }

    $status = new Process(['ps', '-o', 'stat=', '-p', (string) $pid]);
    $status->run();
    $state = trim($status->getOutput());

    return $state !== '' && ! str_starts_with($state, 'Z');
}

function requestServeWorker(int $port): string
{
    $socket = stream_socket_client("tcp://127.0.0.1:{$port}", timeout: 1);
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
    $this->supervisor = startServeWorkers($this->directory, $this->port, null, ['MURMUR_WORKERS' => '2']);
    waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), '(2 workers)'), $this->supervisor);
    $children = serveWorkerPids($this->directory);
    expect($children)->toHaveCount(2);
    expect(substr_count($this->supervisor->getOutput(), 'Murmur is listening on'))->toBe(1);
    expect(requestServeWorker($this->port))->toContain('200 OK');

    $this->supervisor->signal(SIGTERM);
    waitForServeWorkers(fn () => ! $this->supervisor->isRunning());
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
    expect($this->supervisor->getOutput())->toContain('exited during startup')->not->toContain('Murmur is listening on');
    expect(array_filter(serveWorkerPids($this->directory), serveWorkerAlive(...)))->toBe([]);
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('restarts a killed server worker and keeps its sibling', function () {
    fclose($this->listener);
    $this->supervisor = startServeWorkers($this->directory, $this->port);
    waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), '(2 workers)'), $this->supervisor);
    [$victim, $sibling] = serveWorkerPids($this->directory);
    posix_kill($victim, SIGKILL);

    waitForServeWorkers(fn () => count(serveWorkerPids($this->directory)) === 3);
    expect($this->supervisor->getOutput())->toContain('Restarting in 1s');
    expect(serveWorkerAlive($sibling))->toBeTrue();
    expect(serveWorkerAlive($victim))->toBeFalse();
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('shuts down server workers after the supervisor is killed', function () {
    fclose($this->listener);
    $this->supervisor = startServeWorkers($this->directory, $this->port);
    waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), '(2 workers)'), $this->supervisor);
    $children = serveWorkerPids($this->directory);
    expect($children)->toHaveCount(2);
    $this->supervisor->signal(SIGKILL);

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
    ]);
    waitForServeWorkers(fn () => ! $this->supervisor->isRunning());
    expect($this->supervisor->getExitCode())->toBe(1);
    expect($this->supervisor->getOutput())->toContain('exited during startup');
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));
