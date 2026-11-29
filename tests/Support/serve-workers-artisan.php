<?php

use Arttecs\Murmur\Console\Commands\ServeCommand;
use Arttecs\Murmur\Contracts\EventLog;
use Arttecs\Murmur\MurmurManager;
use Arttecs\Murmur\MurmurServiceProvider;
use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\Log\MemoryEventLog;
use Arttecs\Murmur\Server\ServerConfig;
use Arttecs\Murmur\Tests\Support\InMemorySubscriptionRelay;
use Arttecs\Murmur\Tests\Support\MetricsTestServiceProvider;
use Illuminate\Support\ServiceProvider;
use Orchestra\Testbench\Foundation\Application as Testbench;
use Psr\Log\AbstractLogger;
use React\EventLoop\Loop;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;
use Symfony\Component\Console\Input\ArgvInput;

require dirname(__DIR__, 2).'/vendor/autoload.php';

function atomicTestWrite(string $path, string $contents): void
{
    $temporary = $path.'.'.getmypid().'.tmp';
    file_put_contents($temporary, $contents);
    rename($temporary, $path);
}

/** @internal */
class ServeWorkersTestServiceProvider extends ServiceProvider
{
    /** Bind additional workers to test ports when deterministic placement is required. */
    public function register(): void
    {
        if (getenv('MURMUR_TEST_SECOND_PORT')) {
            $this->app->bind(ServeCommand::class, fn () => new class extends ServeCommand
            {
                /** Assign a separate port on platforms that do not balance SO_REUSEPORT. */
                public function makeConfig(): ServerConfig
                {
                    $config = parent::makeConfig();
                    $port = match ($this->internalWorkerIndex()) {
                        2 => getenv('MURMUR_TEST_SECOND_PORT'),
                        3 => getenv('MURMUR_TEST_THIRD_PORT'),
                        default => false,
                    };
                    if ($port !== false) {
                        return new ServerConfig(...array_replace(get_object_vars($config), ['port' => (int) $port]));
                    }

                    return $config;
                }
            });
        }
    }

    /** Register test drivers, relay configuration, and worker lifecycle hooks. */
    public function boot(MurmurManager $manager): void
    {
        if (getenv('MURMUR_TEST_APPLICATION_RELAY')) {
            $manager->relayUsing(fn () => new InMemorySubscriptionRelay);
        }
        config(['logging.channels.throwing-test' => ['driver' => 'throwing-test']]);
        $this->app['log']->extend('throwing-test', fn () => new class extends AbstractLogger
        {
            public function log($level, string|Stringable $message, array $context = []): void
            {
                throw new RuntimeException('Test log handler failed');
            }
        });
        $manager->extend('memory-test', fn () => throw new LogicException, fn () => new MemoryEventLog);
        $manager->extend('process-test', fn () => throw new LogicException, fn () => new class implements EventLog
        {
            private MemoryEventLog $log;

            public function __construct()
            {
                $this->log = new MemoryEventLog;
            }

            public function since(EventId $after, array $topics, int $limit, ?callable $filter = null): PromiseInterface
            {
                return $this->log->since($after, $topics, $limit, $filter);
            }

            public function subscribe(callable $listener): void
            {
                $this->log->subscribe($listener);
            }

            public function onGap(callable $listener): void
            {
                $this->log->onGap($listener);
            }

            public function ready(): PromiseInterface
            {
                $directory = getenv('MURMUR_TEST_WORKERS');
                $index = (new ArgvInput)->getParameterOption('--internal-worker');
                if (is_file($directory.'/hang-'.$index) || is_file($directory.'/hang-all')) {
                    return (new Deferred)->promise();
                }

                if ($index === '2' && getenv('MURMUR_TEST_FAIL_SECOND')) {
                    $ready = new Deferred;
                    Loop::get()->addPeriodicTimer(0.02, function ($timer) use ($directory, $ready): void {
                        if (is_file($directory.'/fail-second')) {
                            Loop::get()->cancelTimer($timer);
                            $ready->reject(new RuntimeException('Only worker two failed'));
                        }
                    });

                    return $ready->promise();
                }

                return $this->log->ready();
            }

            public function healthy(): bool
            {
                touch(getenv('MURMUR_TEST_WORKERS').'/served-'.getmypid());

                return $this->log->healthy();
            }

            public function close(): void
            {
                $this->log->close();
            }
        });

        $manager->serving(static function (): void {
            $directory = getenv('MURMUR_TEST_WORKERS');
            $index = (new ArgvInput)->getParameterOption('--internal-worker');
            touch($directory.'/pid-'.getmypid());
            atomicTestWrite($directory.'/index-'.$index, (string) getmypid());
            atomicTestWrite($directory.'/env-'.getmypid(), app()->environment());
            if (getenv('MURMUR_TEST_SAMPLE_MEMORY')) {
                Loop::get()->addPeriodicTimer(0.05, static function () use ($directory): void {
                    foreach (['before', 'after'] as $phase) {
                        $file = $directory.'/memory-'.getmypid().'-'.$phase;
                        clearstatcache(true, $file);
                        if (is_file($file)) {
                            unlink($file);
                            file_put_contents($file.'-temp', (string) memory_get_usage());
                            rename($file.'-temp', $file.'-result');
                        }
                    }
                });
            }
            if ($index === '2' && is_file($directory.'/stop-before-bootstrap')) {
                unlink($directory.'/stop-before-bootstrap');
                posix_kill(getmypid(), SIGSTOP);
            }
        });
    }
}

$app = Testbench::create(options: ['extra' => ['providers' => [MurmurServiceProvider::class, ServeWorkersTestServiceProvider::class, MetricsTestServiceProvider::class]]]);

exit($app->handleCommand(new ArgvInput));
