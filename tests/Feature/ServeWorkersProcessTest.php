<?php

use Arttecs\Murmur\Server\Auth\Signature;
use Arttecs\Murmur\Server\Auth\TokenIssuer;
use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Tests\Support\SseReader;
use React\Http\Browser;
use React\Promise\PromiseInterface;
use Symfony\Component\Process\InputStream;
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

/** Open a signed stream and capture its control credential. */
function signedServeWorkerStream(int $port, string $topic, ?string $member = null, ?string $after = null, ?string &$control = null): SseReader
{
    $token = (new TokenIssuer('test-secret-with-at-least-32-bytes'))->issue([$topic], 60, $member === null ? null : ['id' => $member]);
    $reader = SseReader::open("http://127.0.0.1:{$port}/sse?topics={$topic}&token=".rawurlencode($token),
        $after === null ? [] : ['Last-Event-ID' => $after]);
    $reader->start(replaying: $after !== null, onConnected: function (array $frame) use (&$control): void {
        $control = json_decode($frame['data'], true)['control'];
    });

    return $reader;
}

function serveWorkerMembers(SseReader $reader): array
{
    $frame = $reader->next();
    expect($frame['event'])->toBe('murmur.presence.members');

    return array_column(json_decode($frame['data'], true)['members'], 'id');
}

function whisperToServeWorker(int $port, string $control, mixed $data = true): PromiseInterface
{
    return (new Browser)->withRejectErrorResponse(false)->post("http://127.0.0.1:{$port}/sse/whisper", [
        'Authorization' => 'Bearer '.$control,
    ], json_encode(['topic' => 'private-room', 'event' => 'client-typing', 'data' => $data], JSON_THROW_ON_ERROR));
}

it('sequences cross-worker membership and replays the same event IDs', function () {
    fclose($this->listener);
    [$this->supervisor, $second] = startMemoryServeWorkers($this->directory, $this->port, ['MURMUR_PRESENCE_LEAVE_GRACE' => '0']);
    $ada = signedServeWorkerStream($this->port, 'presence-room', 'ada');
    $joinedAda = $ada->next();
    expect($joinedAda['event'])->toBe('murmur.presence.joined')
        ->and(serveWorkerMembers($ada))->toBe(['ada']);

    $ben = signedServeWorkerStream($second, 'presence-room', 'ben');
    $joinedBen = $ben->next();
    expect($joinedBen['event'])->toBe('murmur.presence.joined')
        ->and($ada->next())->toBe($joinedBen)
        ->and(serveWorkerMembers($ben))->toBe(['ada', 'ben']);
    $ben->close();
    $leftBen = $ada->next();
    expect($leftBen['event'])->toBe('murmur.presence.left')
        ->and(EventId::tryParse($joinedBen['id'])->compare(EventId::tryParse($joinedAda['id'])))->toBeGreaterThan(0)
        ->and(EventId::tryParse($leftBen['id'])->compare(EventId::tryParse($joinedBen['id'])))->toBeGreaterThan(0);

    $replay = signedServeWorkerStream($second, 'presence-room', 'ada', $joinedAda['id']);
    expect($replay->next())->toBe($joinedBen)->and($replay->next())->toBe($leftBen);
    $replay->attached();
    expect(serveWorkerMembers($replay))->toBe(['ada']);
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('counts duplicate identities globally and enforces the member cap across workers', function () {
    fclose($this->listener);
    [$this->supervisor, $second] = startMemoryServeWorkers($this->directory, $this->port, [
        'MURMUR_PRESENCE_LEAVE_GRACE' => '0', 'MURMUR_PRESENCE_MAX_MEMBERS' => '2',
    ]);
    $observer = signedServeWorkerStream($this->port, 'presence-room', 'observer');
    $observer->next();
    serveWorkerMembers($observer);
    $ada = signedServeWorkerStream($second, 'presence-room', 'ada');
    expect($ada->next())->toBe($observer->next());
    serveWorkerMembers($ada);

    $duplicate = signedServeWorkerStream($this->port, 'presence-room', 'ada');
    expect(serveWorkerMembers($duplicate))->toBe(['observer', 'ada']);
    $denied = signedServeWorkerStream($second, 'presence-room', 'ben');
    expect($denied->next())->toMatchArray(['event' => 'murmur.presence.failed', 'data' => '{"topic":"presence-room","reason":"full"}']);
    $ada->close();
    expect(fn () => $observer->next(0.15))->toThrow(RuntimeException::class, 'Timed out');
    $duplicate->close();
    expect($observer->next())->toMatchArray(['event' => 'murmur.presence.left', 'data' => '{"topic":"presence-room","data":{"id":"ada"}}']);
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('removes the killed worker memberships and excludes them from later snapshots', function () {
    fclose($this->listener);
    [$this->supervisor, $second] = startMemoryServeWorkers($this->directory, $this->port);
    $ada = signedServeWorkerStream($this->port, 'presence-room', 'ada');
    $ada->next();
    serveWorkerMembers($ada);
    $ben = signedServeWorkerStream($second, 'presence-room', 'ben');
    expect($ben->next())->toBe($ada->next());
    serveWorkerMembers($ben);

    posix_kill((int) file_get_contents($this->directory.'/index-2'), SIGKILL);
    expect($ada->next(3))->toMatchArray(['event' => 'murmur.presence.left', 'data' => '{"topic":"presence-room","data":{"id":"ben"}}']);
    $later = signedServeWorkerStream($this->port, 'presence-room', 'ada');
    expect(serveWorkerMembers($later))->toBe(['ada']);
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('joins a presence member when a subscription change arrives through another worker', function () {
    fclose($this->listener);
    [$this->supervisor, $second] = startMemoryServeWorkers($this->directory, $this->port);
    $reader = streamFromServeWorker($this->port);
    $control = null;
    $reader->start(onConnected: function (array $frame) use (&$control): void {
        $control = json_decode($frame['data'], true)['control'];
    });
    $token = (new TokenIssuer('test-secret-with-at-least-32-bytes'))->issue(['presence-room'], 60, ['id' => 'ada']);
    $response = await((new Browser)->withRejectErrorResponse(false)->post("http://127.0.0.1:{$second}/sse/subscriptions", [
        'Authorization' => 'Bearer '.$control,
    ], json_encode(['rev' => 1, 'topics' => ['presence-room'], 'tokens' => [$token]], JSON_THROW_ON_ERROR)));
    expect($response->getStatusCode())->toBe(200);
    do {
        $frame = $reader->next();
    } while ($frame['event'] !== 'murmur.presence.joined');
    expect(serveWorkerMembers($reader))->toBe(['ada']);
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('fans out whispers across workers and excludes the sender', function (bool $applicationRelay) {
    fclose($this->listener);
    [$this->supervisor, $second] = startMemoryServeWorkers($this->directory, $this->port, [
        'MURMUR_CLIENT_EVENTS' => 'true', 'MURMUR_TEST_APPLICATION_RELAY' => $applicationRelay ? '1' : '0',
    ]);
    $sender = signedServeWorkerStream($this->port, 'private-room', control: $control);
    $receiver = signedServeWorkerStream($second, 'private-room');
    $sameWorker = signedServeWorkerStream($this->port, 'private-room');

    expect(await(whisperToServeWorker($this->port, $control))->getStatusCode())->toBe(202)
        ->and($receiver->next())->toMatchArray(['event' => 'client-typing', 'id' => null])
        ->and($sameWorker->next())->toMatchArray(['event' => 'client-typing', 'id' => null])
        ->and(fn () => $sameWorker->next(0.15))->toThrow(RuntimeException::class, 'Timed out')
        ->and(fn () => $sender->next(0.15))->toThrow(RuntimeException::class, 'Timed out');

    expect(await(whisperToServeWorker($second, $control))->getStatusCode())->toBe(202)
        ->and($receiver->next())->toMatchArray(['event' => 'client-typing', 'id' => null]);
})->with([false, true])->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('keeps healthy whisper delivery and publishes flowing with a stopped destination', function () {
    fclose($this->listener);
    [$this->supervisor, $second, $third] = startMemoryServeWorkers($this->directory, $this->port, [
        'MURMUR_CLIENT_EVENTS' => 'true', 'MURMUR_MAX_WHISPER_BYTES' => '60000',
        'MURMUR_WHISPERS_PER_MINUTE' => '6000',
    ], workers: 3);
    $sender = signedServeWorkerStream($this->port, 'private-room', control: $control);
    $recipient = signedServeWorkerStream($third, 'private-room');
    $reader = streamFromServeWorker($third);
    $reader->start();
    $pids = array_map(fn (int $index): int => (int) file_get_contents($this->directory.'/index-'.$index), [1, 2, 3]);
    posix_kill($pids[1], SIGSTOP);
    try {
        foreach (range(1, 20) as $attempt) {
            expect(await(whisperToServeWorker($this->port, $control, str_repeat('x', 58_000)))->getStatusCode())->toBe(202)
                ->and($recipient->next())->toMatchArray(['event' => 'client-typing']);
        }
        expect(await(publishToServeWorker($this->port, ['topic' => 'news', 'event' => 'sentinel']))->getStatusCode())->toBe(202)
            ->and($reader->next())->toMatchArray(['event' => 'sentinel']);
        foreach ($pids as $pid) {
            expect(serveWorkerAlive($pid))->toBeTrue();
        }
    } finally {
        posix_kill($pids[1], SIGCONT);
    }
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('returns 503 for refused local or timed out forwarded supervisor admission', function (string $admission) {
    fclose($this->listener);
    [$this->supervisor, $second] = startMemoryServeWorkers($this->directory, $this->port, [
        'MURMUR_CLIENT_EVENTS' => 'true',
        'MURMUR_RELAY_TIMEOUT' => '0.5',
        'MURMUR_TEST_WHISPER_ADMISSION' => $admission,
    ], testSupervisor: true);
    $sender = signedServeWorkerStream($this->port, 'private-room', control: $control);
    expect(await(whisperToServeWorker($admission === 'refuse' ? $this->port : $second, $control))->getStatusCode())->toBe(503);
})->with(['refuse', 'timeout'])->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

/** Start real HTTP workers with explicitly addressable test ports. */
function startMemoryServeWorkers(string $directory, int $port, array $env = [], bool $testSupervisor = false, int $workers = 2): array
{
    $input = new InputStream;
    $reservation = new Process([PHP_BINARY, '-r', <<<'PHP'
        $listener = stream_socket_server('tcp://127.0.0.1:0', flags: STREAM_SERVER_BIND | STREAM_SERVER_LISTEN,
            context: stream_context_create(['socket' => ['so_reuseport' => true]]));
        $third = stream_socket_server('tcp://127.0.0.1:0', flags: STREAM_SERVER_BIND | STREAM_SERVER_LISTEN,
            context: stream_context_create(['socket' => ['so_reuseport' => true]]));
        echo substr(strrchr(stream_socket_get_name($listener, false), ':'), 1), ' ',
            substr(strrchr(stream_socket_get_name($third, false), ':'), 1), PHP_EOL;
        fgets(STDIN);
        PHP
    ]);
    $reservation->setInput($input);
    $reservation->start();
    $process = null;
    try {
        waitForServeWorkers(fn () => str_ends_with($reservation->getOutput(), PHP_EOL), $reservation);
        [$second, $third] = array_map('intval', explode(' ', trim($reservation->getOutput())));
        $process = startServeWorkers($directory, $port, workers: (string) $workers, env: $env + [
            'MURMUR_DRIVER' => 'http',
            'MURMUR_LIVE_SUBSCRIPTIONS' => 'true',
            'MURMUR_TEST_SECOND_PORT' => (string) $second,
            'MURMUR_TEST_THIRD_PORT' => (string) $third,
            'MURMUR_MAX_BUFFER_BYTES' => '2097152',
            'MURMUR_HEARTBEAT' => '120',
        ], shortDeadlines: $testSupervisor);
        waitForServeWorkers(fn () => str_contains($process->getOutput(), $testSupervisor ? 'Both workers ready' : "({$workers} workers)"), $process);
    } catch (Throwable $error) {
        $process?->stop(2, SIGTERM);

        throw $error;
    } finally {
        $input->write("\n");
        $input->close();
        $reservation->wait();
    }

    return [$process, $second, $third];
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
        expect(fn () => $reconnect->next(8))->toThrow(RuntimeException::class, 'stream closed');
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
        'MURMUR_TEST_STALL_SECONDS' => '2.5',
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

it('replays retained and recovery publishes on a backpressured replacement without loss or duplicates', function () {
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
    file_put_contents($stopFile, '');
    posix_kill($oldPid, SIGKILL);
    waitForServeWorkers(fn () => (int) file_get_contents($indexFile) !== $oldPid && ! file_exists($stopFile), $this->supervisor);
    $newPid = (int) file_get_contents($indexFile);

    try {
        foreach (range(1, 4) as $index) {
            if ($index === 2) {
                posix_kill($newPid, SIGCONT);
            }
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

it('delivers a maximum-size UTF-8 publish to every worker and shares large batch data during replay', function () {
    fclose($this->listener);
    [$this->supervisor, $second] = startMemoryServeWorkers($this->directory, $this->port, [
        'MURMUR_TEST_SAMPLE_MEMORY' => '1',
        'MURMUR_HEARTBEAT' => '60',
    ]);
    waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), '(2 workers)'), $this->supervisor);
    $readers = [streamFromServeWorker($this->port), streamFromServeWorker($second)];
    foreach ($readers as $reader) {
        $reader->start();
    }

    $topics = ['news', ...array_map(fn (int $i) => "topic-{$i}", range(1, 99))];
    $event = ['topics' => $topics, 'event' => 'utf8', 'data' => ''];
    $bytes = 65_536 - strlen(json_encode($event, JSON_THROW_ON_ERROR));
    $event['data'] = str_repeat('日', intdiv($bytes, 3)).str_repeat('x', $bytes % 3);
    $response = await(publishToServeWorker($this->port, $event));
    expect($response->getStatusCode())->toBe(202);
    $ids = json_decode((string) $response->getBody(), true)['ids'];
    expect($ids)->toHaveCount(100);
    foreach ($readers as $reader) {
        expect($reader->next())->toMatchArray(['event' => 'utf8', 'id' => $ids[0]]);
        $reader->close();
    }

    $indexFile = $this->directory.'/index-2';
    $oldPid = (int) file_get_contents($indexFile);
    $memoryFile = $this->directory.'/memory-'.$oldPid;
    file_put_contents($memoryFile.'-before', '');
    waitForServeWorkers(fn () => is_file($memoryFile.'-before-result'), $this->supervisor);
    $before = (int) file_get_contents($memoryFile.'-before-result');
    $replay = [];
    foreach (range(1, 4) as $index) {
        $response = await(publishToServeWorker($this->port, [
            'topics' => array_slice($topics, 0, 30), 'event' => 'array', 'data' => array_fill(0, 26_000, $index),
        ]));
        expect($response->getStatusCode())->toBe(202);
        $replay[] = json_decode((string) $response->getBody(), true)['ids'][0];
    }

    file_put_contents($memoryFile.'-after', '');
    waitForServeWorkers(fn () => is_file($memoryFile.'-after-result'), $this->supervisor);
    $after = (int) file_get_contents($memoryFile.'-after-result');
    expect($before)->toBeGreaterThan(0)
        ->and($after)->toBeGreaterThan(0)
        ->and($after - $before)->toBeLessThan(24 * 1024 * 1024);
    expect((int) file_get_contents($indexFile))->toBe($oldPid)
        ->and($this->supervisor->getOutput())->not->toContain('Restarting');
    posix_kill($oldPid, SIGKILL);
    waitForServeWorkers(fn () => (int) file_get_contents($indexFile) !== $oldPid && str_contains(requestServeWorker($second), '200 OK'), $this->supervisor);
    $reader = streamFromServeWorker($second, $ids[99]);
    $reader->start(replaying: true);
    foreach ($replay as $id) {
        expect($reader->next())->toMatchArray(['event' => 'array', 'id' => $id]);
    }
    $reader->attached();
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('signals a replay gap while keeping a worker that falls off the batch log', function () {
    fclose($this->listener);
    [$this->supervisor, $second] = startMemoryServeWorkers($this->directory, $this->port, ['MURMUR_LOG_SIZE' => '3']);
    waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), '(2 workers)'), $this->supervisor);
    $reader = streamFromServeWorker($second);
    $reader->start();
    $indexFile = $this->directory.'/index-2';
    $pid = (int) file_get_contents($indexFile);
    posix_kill($pid, SIGSTOP);
    try {
        foreach (range(1, 24) as $index) {
            expect(await(publishToServeWorker($this->port, [
                'topic' => 'news', 'event' => 'burst', 'data' => str_repeat('x', 60_000),
            ]))->getStatusCode())->toBe(202);
        }
    } finally {
        posix_kill($pid, SIGCONT);
    }

    $sentinel = await(publishToServeWorker($this->port, ['topic' => 'news', 'event' => 'sentinel']));
    expect($sentinel->getStatusCode())->toBe(202);
    $gaps = 0;
    $ids = [];
    for ($index = 0; $index < 27; $index++) {
        $frame = $reader->next(5);
        if ($frame['event'] === 'murmur.gap') {
            $gaps++;
        } elseif ($frame['event'] === 'sentinel') {
            break;
        } else {
            expect($frame['event'])->toBe('burst');
            $ids[] = $frame['id'];
        }
    }

    expect($frame['event'])->toBe('sentinel')
        ->and($gaps)->toBe(1)
        ->and($ids)->toBe(array_values(array_unique($ids)))
        ->and((int) file_get_contents($indexFile))->toBe($pid)
        ->and($this->supervisor->getOutput())->not->toContain('Restarting');
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('waits for a lagging replica before attaching at the supplied head', function () {
    fclose($this->listener);
    [$this->supervisor, $second] = startMemoryServeWorkers($this->directory, $this->port);
    waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), '(2 workers)'), $this->supervisor);
    $worker = (int) file_get_contents($this->directory.'/index-2');
    $supervisor = $this->supervisor->getPid();
    posix_kill($worker, SIGSTOP);
    try {
        foreach (range(1, 24) as $index) {
            $response = await(publishToServeWorker($this->port, ['topic' => 'news', 'event' => 'old', 'data' => str_repeat('x', 60_000)]));
            expect($response->getStatusCode())->toBe(202);
        }
        $head = json_decode((string) $response->getBody(), true)['id'];
        posix_kill($supervisor, SIGSTOP);
        posix_kill($worker, SIGCONT);
        $reader = streamFromServeWorker($second, $head);
        $reader->start(replaying: true);
    } finally {
        posix_kill($worker, SIGCONT);
        posix_kill($supervisor, SIGCONT);
    }

    expect($reader->attached(5)['id'])->toBe($head);
    $response = await(publishToServeWorker($second, ['topic' => 'news', 'event' => 'fresh']));
    $tail = json_decode((string) $response->getBody(), true)['id'];
    expect($reader->next())->toMatchArray(['event' => 'fresh', 'id' => $tail]);

    $future = streamFromServeWorker($second, '999999999999999999-0');
    $future->start(replaying: true);
    expect($future->attached(5)['id'])->toBe($tail);
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('fails oversized and interrupted relay calls and serves workers during supervisor shutdown', function () {
    fclose($this->listener);
    $this->supervisor = startServeWorkers($this->directory, $this->port, env: [
        'MURMUR_TEST_PROTOCOL_PEERS' => '1',
        'MURMUR_TEST_STALL_SECONDS' => '30',
    ], shortDeadlines: true);
    waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), 'Both workers ready'), $this->supervisor);

    file_put_contents($this->directory.'/oversize', '');
    waitForServeWorkers(fn () => is_file($this->directory.'/oversize-result'), $this->supervisor);
    expect(file_get_contents($this->directory.'/oversize-result'))->toBe('null');
    $origin = (int) file_get_contents($this->directory.'/index-1');
    expect(serveWorkerAlive($origin))->toBeTrue();

    file_put_contents($this->directory.'/oversize-reply', '');
    waitForServeWorkers(fn () => is_file($this->directory.'/oversize-reply-result'), $this->supervisor);
    expect(file_get_contents($this->directory.'/oversize-reply-result'))->toBe('null');

    file_put_contents($this->directory.'/hold', '');
    waitForServeWorkers(fn () => is_file($this->directory.'/call-arrived'), $this->supervisor);
    $indexFile = $this->directory.'/index-2';
    $target = (int) file_get_contents($indexFile);
    posix_kill($target, SIGKILL);
    waitForServeWorkers(fn () => is_file($this->directory.'/hold-result'), $this->supervisor);
    expect(file_get_contents($this->directory.'/hold-result'))->toBe('null');
    waitForServeWorkers(fn () => (int) file_get_contents($indexFile) !== $target, $this->supervisor);

    $this->supervisor->signal(SIGTERM);
    waitForServeWorkers(fn () => is_file($this->directory.'/drain-publish') && is_file($this->directory.'/drain-relay'), $this->supervisor);
    expect(json_decode(file_get_contents($this->directory.'/drain-publish'), true))->toHaveCount(1)
        ->and(json_decode(file_get_contents($this->directory.'/drain-relay'), true))->toBe(['draining' => true]);
    touch($this->directory.'/exit');
    waitForServeWorkers(fn () => ! $this->supervisor->isRunning());
    expect($this->supervisor->getExitCode())->toBe(0);
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('returns 503 without sending publishes that exceed the outbound backlog limit', function () {
    fclose($this->listener);
    [$this->supervisor] = startMemoryServeWorkers($this->directory, $this->port, ['MURMUR_MAX_PAYLOAD_BYTES' => '2000000', 'MURMUR_MAX_BUFFER_BYTES' => '16000000']);
    waitForServeWorkers(fn () => str_contains($this->supervisor->getOutput(), '(2 workers)'), $this->supervisor);
    $reader = streamFromServeWorker($this->port);
    $reader->start();

    $pid = $this->supervisor->getPid();
    posix_kill($pid, SIGSTOP);
    try {
        $requests = [];
        foreach (range(1, 10) as $index) {
            $requests[] = publishToServeWorker($this->port, [
                'topic' => 'news', 'event' => "backlog-{$index}", 'data' => str_repeat('x', 1_050_000),
            ])->then(function ($response) use ($pid) {
                if ($response->getStatusCode() === 503) {
                    posix_kill($pid, SIGCONT);
                }

                return $response;
            });
        }
        $responses = await(all($requests));
    } finally {
        posix_kill($pid, SIGCONT);
    }

    $accepted = [];
    $rejected = [];
    foreach ($responses as $index => $response) {
        $event = 'backlog-'.($index + 1);
        if ($response->getStatusCode() === 202) {
            $accepted[] = $event;
        } else {
            expect($response->getStatusCode())->toBe(503);
            $rejected[] = $event;
        }
    }
    expect($accepted)->not->toBeEmpty()->and($rejected)->not->toBeEmpty();
    expect(await(publishToServeWorker($this->port, ['topic' => 'news', 'event' => 'sentinel']))->getStatusCode())->toBe(202);
    $delivered = [];
    while (($event = $reader->next(3)['event']) !== 'sentinel') {
        $delivered[] = $event;
        expect(count($delivered))->toBeLessThanOrEqual(count($accepted));
    }
    expect($delivered)->toEqualCanonicalizing($accepted);
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('relays a burst beyond the old admission limit and still reaches the live node', function () {
    fclose($this->listener);
    [$this->supervisor, $second] = startMemoryServeWorkers($this->directory, $this->port);
    $controls = [];
    for ($index = 0; $index < 400; $index++) {
        streamFromServeWorker($this->port)->start(onConnected: function (array $frame) use (&$controls): void {
            $controls[] = json_decode($frame['data'], true)['control'];
        });
    }

    $browser = (new Browser)->withRejectErrorResponse(false)->withTimeout(8);
    $change = fn (string $control, int $rev) => $browser->post("http://127.0.0.1:{$second}/sse/subscriptions", [
        'Authorization' => 'Bearer '.$control,
    ], json_encode(['rev' => $rev, 'topics' => ['updates']], JSON_THROW_ON_ERROR));

    $responses = await(all(array_map(fn (string $control) => $change($control, 1), $controls)));
    expect(array_map(fn ($response) => $response->getStatusCode(), $responses))->toBe(array_fill(0, 400, 200))
        ->and(await($change($controls[0], 2))->getStatusCode())->toBe(200);
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

/** Write a complete HTTP publish while leaving its response pending. */
function writeServeWorkerPublish(int $port, string $name)
{
    $body = json_encode(['topic' => 'news', 'event' => $name], JSON_THROW_ON_ERROR);
    $time = time();
    $signature = Signature::sign('test-secret-with-at-least-32-bytes', $time, $body);
    $socket = stream_socket_client("tcp://127.0.0.1:{$port}", timeout: 2);
    $wire = "POST /publish HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n"
        ."X-Murmur-Timestamp: {$time}\r\nX-Murmur-Signature: {$signature}\r\n"
        .'Content-Length: '.strlen($body)."\r\n\r\n".$body;
    expect(fwrite($socket, $wire))->toBe(strlen($wire));
    stream_set_timeout($socket, 6);

    return $socket;
}

it('acknowledges a publish after its batch is trimmed from the supervisor log', function () {
    fclose($this->listener);
    [$this->supervisor, $second] = startMemoryServeWorkers($this->directory, $this->port, ['MURMUR_LOG_SIZE' => '3']);
    $worker = (int) file_get_contents($this->directory.'/index-2');
    $supervisor = $this->supervisor->getPid();
    $reader = streamFromServeWorker($this->port);
    $reader->start();
    $publish = null;
    $burst = ['topic' => 'news', 'event' => 'burst', 'data' => str_repeat('x', 60_000)];
    try {
        posix_kill($worker, SIGSTOP);
        for ($index = 0; $index < 10; $index++) {
            expect(await(publishToServeWorker($this->port, $burst))->getStatusCode())->toBe(202);
            expect($reader->next(5)['event'])->toBe('burst');
        }
        posix_kill($supervisor, SIGSTOP);
        posix_kill($worker, SIGCONT);
        $publish = writeServeWorkerPublish($second, 'trimmed');
        expect(requestServeWorker($second))->toContain('200 OK');
        posix_kill($worker, SIGSTOP);
        posix_kill($supervisor, SIGCONT);
        $event = $reader->next(3);
        expect($event['event'])->toBe('trimmed');

        for ($index = 0; $index < 8; $index++) {
            expect(await(publishToServeWorker($this->port, $burst))->getStatusCode())->toBe(202);
            expect($reader->next(5)['event'])->toBe('burst');
        }
        posix_kill($worker, SIGCONT);
        $reply = stream_get_contents($publish);
        expect($reply)->toContain('202 Accepted')->toContain('"id":"'.$event['id'].'"');
    } finally {
        posix_kill($worker, SIGCONT);
        posix_kill($supervisor, SIGCONT);
        if (is_resource($publish)) {
            fclose($publish);
        }
    }
})->skip(! extension_loaded('pcntl') || ! extension_loaded('posix'));

it('rejects a publish when the supervisor resumes after the accept deadline', function () {
    fclose($this->listener);
    [$this->supervisor] = startMemoryServeWorkers($this->directory, $this->port);
    $reader = streamFromServeWorker($this->port);
    $reader->start();
    $supervisor = $this->supervisor->getPid();
    posix_kill($supervisor, SIGSTOP);
    $publish = null;
    try {
        $publish = writeServeWorkerPublish($this->port, 'expired');
        expect(requestServeWorker($this->port))->toContain('200 OK');
        $read = [$publish];
        $write = $except = [];
        expect(stream_select($read, $write, $except, 4, 250_000))->toBe(0);
        posix_kill($supervisor, SIGCONT);
        expect(stream_get_contents($publish))->toContain('503 Service Unavailable');
    } finally {
        posix_kill($supervisor, SIGCONT);
        if (is_resource($publish)) {
            fclose($publish);
        }
    }

    expect(await(publishToServeWorker($this->port, ['topic' => 'news', 'event' => 'sentinel']))->getStatusCode())->toBe(202);
    expect($reader->next(5)['event'])->toBe('sentinel');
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

it('delivers a tab-excluded publish live and on replay across HTTP workers', function () {
    fclose($this->listener);
    [$this->supervisor, $second] = startMemoryServeWorkers($this->directory, $this->port);
    $base = str_repeat('a', 32);
    $tab = '0123456789abcdef';
    $matching = "http://127.0.0.1:{$second}/sse?topics=news&connection={$base}";
    $other = "http://127.0.0.1:{$this->port}/sse?topics=news";
    $readers = [SseReader::open($matching), SseReader::open($other)];
    foreach ($readers as $reader) {
        $reader->start(onConnected: function (array $frame): void {
            expect(json_decode($frame['data'], true)['capabilities'])->toContain('tab-exclusion');
        });
    }
    $anchor = await(publishToServeWorker($this->port, ['topic' => 'news', 'event' => 'anchor']));
    expect($anchor->getStatusCode())->toBe(202);
    $after = json_decode((string) $anchor->getBody(), true)['id'];
    $response = await(publishToServeWorker($this->port, [
        'topics' => ['news'], 'event' => 'updated', 'data' => 42, 'except' => $base.'.'.$tab,
    ]));
    expect($response->getStatusCode())->toBe(202);
    $id = json_decode((string) $response->getBody(), true)['ids'][0];
    foreach ($readers as $index => $reader) {
        expect($reader->next()['id'])->toBe($after);
        $frame = $reader->next();
        expect($frame['id'])->toBe($id)
            ->and(json_decode($frame['data'], true))->toBe(['topic' => 'news', 'data' => 42] + ($index === 0 ? ['except_tab' => $tab] : []));
        $reader->close();
    }
    foreach ([$matching, $other] as $index => $url) {
        $reader = SseReader::open($url, ['Last-Event-ID' => $after]);
        $reader->start(replaying: true);
        $frame = $reader->next();
        expect($frame['id'])->toBe($id)
            ->and(json_decode($frame['data'], true))->toBe(['topic' => 'news', 'data' => 42] + ($index === 0 ? ['except_tab' => $tab] : []));
        $reader->attached();
        $reader->close();
    }
});
