<?php

use Arttecs\Murmur\Contracts\EventLog;
use Arttecs\Murmur\MurmurManager;
use Arttecs\Murmur\MurmurServiceProvider;
use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\Log\MemoryEventLog;
use Arttecs\Murmur\Tests\Support\MetricsTestServiceProvider;
use Illuminate\Support\ServiceProvider;
use Orchestra\Testbench\Foundation\Application as Testbench;
use Psr\Log\AbstractLogger;
use React\EventLoop\Loop;
use React\Promise\Deferred;
use React\Promise\PromiseInterface;
use Symfony\Component\Console\Input\ArgvInput;

require dirname(__DIR__, 2).'/vendor/autoload.php';

/** @internal */
class ServeWorkersTestServiceProvider extends ServiceProvider
{
    public function boot(MurmurManager $manager): void
    {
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
            file_put_contents($directory.'/index-'.$index, (string) getmypid());
            file_put_contents($directory.'/env-'.getmypid(), app()->environment());
        });
    }
}

$app = Testbench::create(options: ['extra' => ['providers' => [MurmurServiceProvider::class, ServeWorkersTestServiceProvider::class, MetricsTestServiceProvider::class]]]);

exit($app->handleCommand(new ArgvInput));
