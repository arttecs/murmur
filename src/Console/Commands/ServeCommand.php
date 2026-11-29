<?php

namespace Arttecs\Murmur\Console\Commands;

use Arttecs\Murmur\Contracts\EventLog;
use Arttecs\Murmur\Metrics\Snapshot;
use Arttecs\Murmur\MurmurManager;
use Arttecs\Murmur\MurmurServiceProvider;
use Arttecs\Murmur\Server\Http\Origin;
use Arttecs\Murmur\Server\LifecycleRecorder;
use Arttecs\Murmur\Server\Log\MemoryEventLog;
use Arttecs\Murmur\Server\Log\RedisEventLog;
use Arttecs\Murmur\Server\Log\ReplicaEventLog;
use Arttecs\Murmur\Server\LoopBackend;
use Arttecs\Murmur\Server\PeriodicTimer;
use Arttecs\Murmur\Server\Presence\PresenceFrames;
use Arttecs\Murmur\Server\Presence\RedisPresenceKeys;
use Arttecs\Murmur\Server\Presence\WorkerPresenceStore;
use Arttecs\Murmur\Server\Process\BatchLog;
use Arttecs\Murmur\Server\Process\Channel;
use Arttecs\Murmur\Server\Process\Sequencer;
use Arttecs\Murmur\Server\Process\Supervisor;
use Arttecs\Murmur\Server\Process\WorkerBus;
use Arttecs\Murmur\Server\Process\WorkerProtocol;
use Arttecs\Murmur\Server\Relay\ChannelSubscriptionRelay;
use Arttecs\Murmur\Server\Relay\ChannelWhisperFanout;
use Arttecs\Murmur\Server\Server;
use Arttecs\Murmur\Server\ServerConfig;
use Arttecs\Murmur\Worker\LifecycleConfig;
use Arttecs\Murmur\Worker\Worker;
use Illuminate\Console\Command;
use Illuminate\Support\Facades\Log;
use Illuminate\Support\ProcessUtils;
use InvalidArgumentException;
use React\ChildProcess\Process;
use React\EventLoop\Loop;
use React\EventLoop\LoopInterface;
use React\Promise\Deferred;
use RuntimeException;
use Symfony\Component\Console\Input\ArgvInput;
use Symfony\Component\Console\Input\InputInterface;
use Symfony\Component\Console\Input\InputOption;
use Symfony\Component\Console\Output\OutputInterface;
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

    /** Register the public worker count option. */
    public function __construct()
    {
        parent::__construct();

        $this->addOption('workers', null, InputOption::VALUE_REQUIRED, 'Number of server workers (1 to 64)');
    }

    /**
     * Bind the internal option only for child invocations on all supported Symfony versions.
     */
    public function run(InputInterface $input, OutputInterface $output): int
    {
        if (! $input instanceof ArgvInput || ! $input->hasParameterOption('--internal-worker', true)) {
            return parent::run($input, $output);
        }

        $definition = $this->getNativeDefinition();
        $this->setDefinition(clone $definition);
        $this->addOption('internal-worker', null, InputOption::VALUE_REQUIRED);
        $this->addOption('internal-memory', null, InputOption::VALUE_REQUIRED);

        try {
            return parent::run($input, $output);
        } finally {
            $this->setDefinition($definition);
        }
    }

    /**
     * Start the server and run its event loop until shutdown.
     */
    public function handle(): int
    {
        $loop = Loop::get();
        $manager = app(MurmurManager::class);
        $backend = new LoopBackend($loop::class);

        try {
            $index = $this->internalWorkerIndex();
            $count = $index === null ? $this->workerCount($this->option('workers') ?? config('murmur.server.workers', 1)) : 1;
            if ($count > 1 && ! extension_loaded('pcntl')) {
                throw new InvalidArgumentException('Several Murmur workers require ext-pcntl.');
            }

            if ($count > 1 && $this->listenPort() === 0) {
                throw new InvalidArgumentException('Several Murmur workers require a non-zero port.');
            }

            $config = $this->makeConfig();
            $gcInterval = config('murmur.server.gc_interval');

            if (! is_numeric($gcInterval) || ! is_finite((float) $gcInterval) || ((float) $gcInterval !== 0.0 && (float) $gcInterval < 1)) {
                throw new InvalidArgumentException('The gc_interval setting must be 0 or at least 1 second.');
            }

            $gcInterval = (float) $gcInterval;
            $backend->validate($config->maxSockets);
            $relay = $config->liveSubscriptions ? $manager->subscriptionRelay() : null;
            $channel = $this->logChannel();
            $supervisor = $count > 1
                ? $this->makeSupervisor($loop, $manager, $config, $relay !== null, $count, $channel)
                : null;
            $metrics = $supervisor === null ? $manager->metricsConfiguration() : null;
            $lifecycle = $supervisor === null ? LifecycleConfig::from(config()) : null;
            $recorder = $lifecycle === null ? null : new LifecycleRecorder($lifecycle->buffer);
            $worker = $metrics === null && $lifecycle === null ? null : new Worker(
                $loop,
                $metrics,
                $index === null ? $this->workerNode($config->port) : $this->indexedWorkerNode($config->port, $index),
                $this->metricsWorkerCommand($index),
                $lifecycle,
                $recorder,
            );
        } catch (InvalidArgumentException|RuntimeException $exception) {
            $this->error($exception->getMessage());

            return self::FAILURE;
        }

        if ($supervisor !== null) {
            return $supervisor->run();
        }

        if ($index === null && ($notice = $backend->notice()) !== null) {
            $this->info($notice);
        }

        $control = null;
        $server = null;
        $signals = [];
        $deferShutdown = null;
        $shuttingDown = false;
        $exitCode = self::SUCCESS;
        $gcTimer = null;
        $restoreGc = false;

        try {
            try {
                $worker?->launch();
                $capacity = $index === null ? null : $this->option('internal-memory');
                $bus = null;
                $channelRelay = null;
                if ($capacity === null) {
                    $control = $index === null ? null : Channel::inherited($loop);
                    $log = $this->makeLog();
                } else {
                    $control = Channel::inherited($loop, WorkerProtocol::frameLimit($config->maxPayloadBytes, $config->maxTopicsPerPublish, $config->maxTopicsPerConnection, $config->presenceMaxMemberBytes, $config->presenceMaxMembers, $config->maxWhisperBytes), WorkerProtocol::frameLimit($config->maxPayloadBytes, $config->maxTopicsPerPublish, $config->maxTopicsPerConnection, $config->presenceMaxMemberBytes, 0, $config->maxWhisperBytes));
                    $size = filter_var($capacity, FILTER_VALIDATE_INT, ['options' => ['min_range' => 1]]);
                    if ($size === false) {
                        throw new InvalidArgumentException('Invalid Murmur worker log capacity.');
                    }
                    $log = new ReplicaEventLog($size);
                    $channelRelay = $config->liveSubscriptions && ($relay === null || $config->clientEvents) ? new ChannelSubscriptionRelay($control, $loop) : null;
                    $relay ??= $channelRelay;
                    $bus = new WorkerBus($control, $loop, $log, $channelRelay);
                }
                $server = new Server(
                    $config,
                    $log,
                    $loop,
                    $channel === null ? null : Log::channel($channel),
                    $manager->subscriptionAuthorizer(),
                    $recorder,
                    $relay,
                    makePresenceStore: $bus === null ? null : fn () => new WorkerPresenceStore($bus, $log, $config->presenceMaxMemberBytes, $config->presenceMaxMembers),
                    forwardPublish: $bus === null ? null : $bus->publish(...),
                    whisperFanout: $bus !== null && $config->clientEvents ? new ChannelWhisperFanout($bus) : null,
                    workerRelay: $channelRelay,
                );
            } catch (InvalidArgumentException|RuntimeException $exception) {
                $this->error($exception->getMessage());

                return self::FAILURE;
            }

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

            $control?->onClose($deferShutdown);
            if ($bus === null) {
                $control?->receive(static function (array $message): void {});
            }

            $server->listen()->then(function () use ($server, $worker, $control, &$shuttingDown): void {
                if ($shuttingDown) {
                    return;
                }

                if ($control === null) {
                    $this->info('Murmur is listening on '.$server->address());
                } else {
                    $control->send(['type' => 'ready', 'address' => $server->address()]);
                }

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
            $shuttingDown = true;
            $control?->close();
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

    /** Resolve the configured server log channel. */
    protected function logChannel(): ?string
    {
        $channel = config('murmur.server.log_channel');
        if ($channel !== null && config("logging.channels.{$channel}") === null) {
            throw new InvalidArgumentException("Log channel [{$channel}] is not defined.");
        }

        return $channel;
    }

    /** Resolve the listening port from the option or configuration. */
    protected function listenPort(): int
    {
        return (int) ($this->option('port') ?? config('murmur.server.port'));
    }

    /** Read the supervisor-assigned worker index. */
    protected function internalWorkerIndex(): ?int
    {
        return $this->input->hasOption('internal-worker')
            ? $this->workerCount($this->option('internal-worker'))
            : null;
    }

    /** Validate and normalize the configured worker count. */
    protected function workerCount(mixed $value): int
    {
        if (is_string($value) && trim($value) === '') {
            return 1;
        }

        if ((! is_int($value) && (! is_string($value) || preg_match('/\A[0-9]+\z/', $value) !== 1))
            || (int) $value < 1 || (int) $value > 64) {
            throw new InvalidArgumentException('The workers setting must be an integer from 1 to 64.');
        }

        return (int) $value;
    }

    /** Validate the multi-worker configuration and construct the supervisor. */
    protected function makeSupervisor(LoopInterface $loop, MurmurManager $manager, ServerConfig $config, bool $hasRelay, int $count, ?string $channel): Supervisor
    {
        if (Process::isSigchildEnabled()) {
            throw new InvalidArgumentException('Murmur supervisor requires PHP built without --enable-sigchild.');
        }

        $driver = config('murmur.driver');
        $log = $driver === 'redis' ? null : $manager->eventLog();
        $sequencer = null;
        try {
            if ($log instanceof MemoryEventLog) {
                $sequencer = new Sequencer(new BatchLog($log->capacity()), $config->maxTopicsPerPublish, WorkerProtocol::frameLimit($config->maxPayloadBytes, $config->maxTopicsPerPublish, $config->maxTopicsPerConnection, $config->presenceMaxMemberBytes, $config->presenceMaxMembers, $config->maxWhisperBytes),
                    maxMembers: $config->presence ? $config->presenceMaxMembers : 0, memberBytes: $config->presenceMaxMemberBytes,
                    whisperBytes: $config->clientEvents ? WorkerProtocol::whisperLimit($config->maxWhisperBytes, $config->presenceMaxMemberBytes) : 0,
                    presenceEntries: WorkerProtocol::presenceEntries($config->maxConnections, $config->maxTopicsPerConnection),
                    inboundFrameLimit: WorkerProtocol::frameLimit($config->maxPayloadBytes, $config->maxTopicsPerPublish, $config->maxTopicsPerConnection, $config->presenceMaxMemberBytes, 0, $config->maxWhisperBytes));
            } else {
                if ($config->liveSubscriptions && ! $hasRelay) {
                    throw new InvalidArgumentException('Several Murmur workers require a subscription relay when live subscriptions are enabled.');
                }

                if ($log !== null && $config->clientEvents && $hasRelay && ! $log instanceof RedisEventLog) {
                    throw new InvalidArgumentException('MURMUR_CLIENT_EVENTS requires Redis fan-out when a subscription relay is configured.');
                }
            }
        } finally {
            if ($sequencer === null) {
                $log?->close();
            }
        }

        if ($manager->metricsConfiguration() !== null || LifecycleConfig::from(config()) !== null) {
            $this->indexedWorkerNode($config->port, $count);
        }
        $command = $this->artisanCommand().' murmur:serve --host='.ProcessUtils::escapeArgument($config->host).' --port='.$config->port;
        if ($this->input instanceof ArgvInput && $this->input->hasParameterOption('--env', true)) {
            $command .= ' --env='.ProcessUtils::escapeArgument((string) $this->input->getParameterOption('--env', '', true));
        }

        if ($sequencer !== null) {
            $command .= ' --internal-memory='.$log->capacity();
        }

        $logger = $channel === null ? null : Log::channel($channel);

        if (PHP_OS_FAMILY !== 'Linux') {
            $this->info('This operating system does not balance connections between Murmur workers.');
        }

        return new Supervisor(
            $loop,
            $count,
            $config->shutdownGraceSeconds,
            $command,
            fn (string $address, int $workers) => $this->info("Murmur is listening on {$address} ({$workers} workers)"),
            $logger === null ? $this->warn(...) : $logger->warning(...),
            $this->error(...),
            $config->host.':'.$config->port,
            notice: function () use ($loop): void {
                if (($notice = (new LoopBackend($loop::class))->notice()) !== null) {
                    $this->info($notice);
                }
            },
            sequencer: $sequencer,
        );
    }

    /** Build and validate a distinct node name for a serving worker. */
    protected function indexedWorkerNode(int $port, int $index): string
    {
        $node = $this->workerNode($port).':'.$index;
        if (! Snapshot::validNode($node)) {
            throw new InvalidArgumentException(Snapshot::INVALID_NODE_MESSAGE);
        }

        return $node;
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
        return $this->artisanCommand().' murmur:worker';
    }

    /**
     * Keep the supervisor pipes out of the metrics worker.
     *
     * Worker::launch replaces descriptor 3 with its acknowledgement pipe and
     * prepends exec. Close descriptor 4 in that exec before invoking PHP.
     */
    protected function metricsWorkerCommand(?int $index): string
    {
        return ($index === null ? '' : Channel::OUTPUT.'>&-; exec ').$this->workerCommand();
    }

    /** Build the command prefix for the current Artisan entry point. */
    protected function artisanCommand(): string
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

        return ProcessUtils::escapeArgument(PHP_BINARY).' '.ProcessUtils::escapeArgument($path);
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

        $presence = config('murmur.server.presence', true);
        if (is_string($presence) && trim($presence) === '') {
            $presence = true;
        }

        $presence = filter_var($presence, FILTER_VALIDATE_BOOL, FILTER_NULL_ON_FAILURE)
            ?? throw new InvalidArgumentException('The murmur.server.presence setting must be a boolean.');

        if ($presence && config('murmur.driver') === 'redis') {
            RedisPresenceKeys::prefix(MurmurServiceProvider::fullStreamKey());
        }

        $presenceMaxMembers = filter_var(config('murmur.server.presence_max_members', 100), FILTER_VALIDATE_INT);
        $presenceMaxMemberBytes = filter_var(config('murmur.server.presence_max_member_bytes', 2048), FILTER_VALIDATE_INT);
        $presenceLeaveGrace = config('murmur.server.presence_leave_grace', 5);

        if ($presenceMaxMembers === false || $presenceMaxMemberBytes === false || ! is_numeric($presenceLeaveGrace)) {
            throw new InvalidArgumentException('The murmur.server presence_max_members and presence_max_member_bytes settings must be integers, and presence_leave_grace must be numeric.');
        }

        $config = new ServerConfig(
            secret: (string) config('murmur.secret'),
            host: (string) ($this->option('host') ?? config('murmur.server.host')),
            port: $this->listenPort(),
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
            reusePort: $this->internalWorkerIndex() !== null,
            presence: $presence,
            presenceMaxMembers: $presenceMaxMembers,
            presenceMaxMemberBytes: $presenceMaxMemberBytes,
            presenceLeaveGraceSeconds: (float) $presenceLeaveGrace,
            clientEvents: filter_var(config('murmur.server.client_events', false), FILTER_VALIDATE_BOOL, FILTER_NULL_ON_FAILURE)
                ?? throw new InvalidArgumentException('The murmur.server.client_events setting must be a boolean.'),
            maxWhisperBytes: filter_var(config('murmur.server.max_whisper_bytes', 4096), FILTER_VALIDATE_INT, FILTER_NULL_ON_FAILURE)
                ?? throw new InvalidArgumentException('The murmur.server.max_whisper_bytes setting must be an integer.'),
            whispersPerMinute: filter_var(config('murmur.server.whispers_per_minute', 300), FILTER_VALIDATE_INT, FILTER_NULL_ON_FAILURE)
                ?? throw new InvalidArgumentException('The murmur.server.whispers_per_minute setting must be an integer.'),
            whisperSendsPerMinute: filter_var(config('murmur.server.whisper_sends_per_minute', 6000), FILTER_VALIDATE_INT, FILTER_NULL_ON_FAILURE)
                ?? throw new InvalidArgumentException('The murmur.server.whisper_sends_per_minute setting must be an integer.'),
            relayPrefix: config('murmur.redis.relay_prefix', 'murmur:relay'),
        );

        if ($presence && config('murmur.driver') === 'redis') {
            PresenceFrames::validateRedisPayload($config->maxPayloadBytes, $config->presenceMaxMemberBytes);
        }

        return $config;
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
