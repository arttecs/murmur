<?php

namespace Arttecs\Murmur\Console\Commands;

use Arttecs\Murmur\Contracts\EventLog;
use Arttecs\Murmur\Metrics\Snapshot;
use Arttecs\Murmur\MurmurManager;
use Arttecs\Murmur\Server\Http\Origin;
use Arttecs\Murmur\Server\LifecycleRecorder;
use Arttecs\Murmur\Server\LoopBackend;
use Arttecs\Murmur\Server\PeriodicTimer;
use Arttecs\Murmur\Server\Server;
use Arttecs\Murmur\Server\ServerConfig;
use Arttecs\Murmur\Worker\LifecycleConfig;
use Arttecs\Murmur\Worker\Worker;
use Illuminate\Console\Command;
use Illuminate\Support\Facades\Log;
use Illuminate\Support\ProcessUtils;
use InvalidArgumentException;
use React\EventLoop\Loop;
use React\EventLoop\LoopInterface;
use React\Promise\Deferred;
use RuntimeException;
use Symfony\Component\Console\Input\ArgvInput;
use Throwable;

use function Illuminate\Support\artisan_binary;
use function React\Promise\all;

/**
 * Start the Murmur SSE server from a Laravel application.
 *
 * @internal
 */
class ServeCommand extends Command
{
    /**
     * The command name and its listening address options.
     */
    protected $signature = 'murmur:serve {--host=} {--port=}';

    /**
     * The command description shown by Artisan.
     */
    protected $description = 'Start the Murmur SSE server';

    /**
     * Start the server and run its event loop until shutdown.
     */
    public function handle(): int
    {
        $loop = Loop::get();
        $manager = app(MurmurManager::class);
        $backend = new LoopBackend($loop::class);

        try {
            $config = $this->makeConfig();
            $gcInterval = config('murmur.server.gc_interval');

            if (! is_numeric($gcInterval) || ! is_finite((float) $gcInterval) || ((float) $gcInterval !== 0.0 && (float) $gcInterval < 1)) {
                throw new InvalidArgumentException('The gc_interval setting must be 0 or at least 1 second.');
            }

            $gcInterval = (float) $gcInterval;
            $backend->validate($config->maxSockets);
            $relay = $config->liveSubscriptions ? $manager->subscriptionRelay() : null;
            $metrics = $manager->metricsConfiguration();
            $lifecycle = LifecycleConfig::from(config());
            $recorder = $lifecycle === null ? null : new LifecycleRecorder($lifecycle->buffer);
            $worker = $metrics === null && $lifecycle === null ? null : new Worker(
                $loop,
                $metrics,
                $this->workerNode($config->port),
                $this->workerCommand(),
                $lifecycle,
                $recorder,
            );
        } catch (InvalidArgumentException $exception) {
            $this->error($exception->getMessage());

            return self::FAILURE;
        }

        $channel = config('murmur.server.log_channel');

        if ($channel !== null && config("logging.channels.{$channel}") === null) {
            $this->error("Log channel [{$channel}] is not defined.");

            return self::FAILURE;
        }

        try {
            $worker?->launch();
        } catch (RuntimeException $exception) {
            $this->error($exception->getMessage());

            return self::FAILURE;
        }

        if (($notice = $backend->notice()) !== null) {
            $this->info($notice);
        }

        $server = null;
        $signals = [];
        $deferShutdown = null;
        $shuttingDown = false;
        $exitCode = self::SUCCESS;
        $gcTimer = null;
        $restoreGc = false;

        try {
            try {
                $log = $this->makeLog();
            } catch (InvalidArgumentException $exception) {
                $this->error($exception->getMessage());

                return self::FAILURE;
            }

            $server = new Server(
                $config,
                $log,
                $loop,
                $channel === null ? null : Log::channel($channel),
                $manager->subscriptionAuthorizer(),
                $recorder,
                $relay,
            );
            $manager->callServingCallbacks($server, $loop);

            $signals = extension_loaded('pcntl') ? [SIGTERM, SIGINT] : [];
            $shutdown = function () use ($server, $worker, $config, $loop, &$shuttingDown): void {
                if ($shuttingDown) {
                    return;
                }

                $shuttingDown = true;
                if ($worker === null) {
                    $server->shutdown()->then($loop->stop(...));

                    return;
                }

                $drained = new Deferred;
                $stopped = $worker->stop($drained->promise(), $config->shutdownGraceSeconds);
                $server->shutdown()->then($drained->resolve(...));

                all([$stopped, $drained->promise()])->then($loop->stop(...));
            };

            $deferShutdown = fn () => $loop->futureTick($shutdown);

            foreach ($signals as $signal) {
                $loop->addSignal($signal, $deferShutdown);
            }

            $server->listen()->then(function () use ($server, $worker): void {
                $this->info('Murmur is listening on '.$server->address());
                $worker?->start($server->metrics());
            }, function (Throwable $error) use (&$exitCode, $loop, &$shuttingDown): void {
                if ($shuttingDown) {
                    return;
                }

                $this->error($error->getMessage());
                $exitCode = self::FAILURE;
                $loop->futureTick($loop->stop(...));
            });

            if ($gcInterval > 0) {
                $restoreGc = gc_enabled();
                gc_disable();
                $gcTimer = new PeriodicTimer($loop, $gcInterval, (new CollectCycles($server->metrics()))(...));
            }

            $loop->run();
        } finally {
            $gcTimer?->cancel();

            if ($restoreGc) {
                gc_enable();
            }

            if ($deferShutdown !== null) {
                foreach ($signals as $signal) {
                    $loop->removeSignal($signal, $deferShutdown);
                }
            }

            try {
                $server?->close();
            } finally {
                if ($worker !== null) {
                    $this->stopWorker($worker, $loop);
                }
            }
        }

        return $exitCode;
    }

    /**
     * Resolve the same node name for metrics and lifecycle records.
     *
     * @throws InvalidArgumentException
     */
    protected function workerNode(int $port): string
    {
        $node = config('murmur.metrics.node');

        if ($node !== null && (! is_string($node) || trim($node) !== '')) {
            if (! Snapshot::validNode($node)) {
                throw new InvalidArgumentException(Snapshot::INVALID_NODE_MESSAGE);
            }

            return $node;
        }

        $host = gethostname();

        return $host === false ? '' : $host.':'.$port;
    }

    /**
     * Build the worker command using the running PHP and Artisan entry point.
     *
     * @throws InvalidArgumentException
     */
    protected function workerCommand(): string
    {
        $artisan = artisan_binary();

        if ($artisan === 'artisan') {
            $artisan = $this->input instanceof ArgvInput && isset($_SERVER['SCRIPT_FILENAME'])
                ? $_SERVER['SCRIPT_FILENAME']
                : base_path('artisan');
        }

        $path = realpath($artisan);

        if ($path === false || ! is_file($path)) {
            throw new InvalidArgumentException('Murmur could not locate the Artisan entry point for its worker.');
        }

        return ProcessUtils::escapeArgument(PHP_BINARY).' '.ProcessUtils::escapeArgument($path).' murmur:worker';
    }

    /**
     * Reap any worker still running if the event loop stopped outside graceful shutdown.
     */
    protected function stopWorker(Worker $worker, LoopInterface $loop): void
    {
        $stopped = false;
        $shutdown = $worker->stop()->then(function () use (&$stopped): void {
            $stopped = true;
        });

        if (! $stopped) {
            $shutdown->then($loop->stop(...));
            $cap = $loop->addTimer(2.0, $loop->stop(...));
            $loop->run();
            $loop->cancelTimer($cap);
        }
    }

    /**
     * Build the server configuration using Laravel settings and command options.
     *
     * @throws InvalidArgumentException
     */
    public function makeConfig(): ServerConfig
    {
        $liveSubscriptions = config('murmur.server.live_subscriptions', true);
        if (is_string($liveSubscriptions) && trim($liveSubscriptions) === '') {
            $liveSubscriptions = true;
        }

        $liveSubscriptions = filter_var($liveSubscriptions, FILTER_VALIDATE_BOOL, FILTER_NULL_ON_FAILURE)
            ?? throw new InvalidArgumentException('The murmur.server.live_subscriptions setting must be a boolean.');

        return new ServerConfig(
            secret: (string) config('murmur.secret'),
            host: (string) ($this->option('host') ?? config('murmur.server.host')),
            port: (int) ($this->option('port') ?? config('murmur.server.port')),
            heartbeatSeconds: (float) config('murmur.server.heartbeat'),
            retryMs: (int) config('murmur.server.retry_ms'),
            maxConnections: (int) config('murmur.server.max_connections'),
            maxTopicsPerConnection: (int) config('murmur.server.max_topics_per_connection'),
            maxPayloadBytes: (int) config('murmur.server.max_payload_bytes'),
            maxBufferBytes: (int) config('murmur.server.max_buffer_bytes'),
            allowedOrigins: config('murmur.server.allowed_origins'),
            publishEnabled: config('murmur.driver') !== 'redis',
            signatureToleranceSeconds: (int) config('murmur.server.signature_tolerance'),
            maxSockets: (int) config('murmur.server.max_sockets'),
            requestTimeoutSeconds: (float) config('murmur.server.request_timeout'),
            maxReplayEvents: (int) config('murmur.server.max_replay_events'),
            shutdownGraceSeconds: (float) config('murmur.server.shutdown_grace'),
            loopLagThresholdMs: (int) config('murmur.server.loop_lag_threshold_ms'),
            shutdownSpreadSeconds: (float) config('murmur.server.shutdown_spread'),
            backlog: (int) config('murmur.server.backlog'),
            maxTopicsPerPublish: (int) config('murmur.server.max_topics_per_publish'),
            publicOrigin: $this->publicOrigin((string) config('murmur.public_url')),
            maxSubscriptionBytes: (int) config('murmur.server.max_subscription_bytes'),
            liveSubscriptions: $liveSubscriptions,
            subscriptionChangesPerMinute: (int) config('murmur.server.subscription_changes_per_minute'),
            relayTimeoutSeconds: (float) config('murmur.server.relay_timeout'),
            relaySendsPerMinute: (int) config('murmur.server.relay_sends_per_minute', 6000),
        );
    }

    /**
     * Derive a usable origin from the configured public URL.
     */
    protected function publicOrigin(string $publicUrl): ?string
    {
        $url = parse_url($publicUrl);

        return isset($url['scheme'], $url['host'])
            ? Origin::normalize($url['scheme'].'://'.$url['host'].(isset($url['port']) ? ':'.$url['port'] : ''))
            : null;
    }

    /**
     * Create the event log for the configured server driver.
     *
     * @throws InvalidArgumentException
     */
    public function makeLog(): EventLog
    {
        return app(MurmurManager::class)->eventLog();
    }
}
