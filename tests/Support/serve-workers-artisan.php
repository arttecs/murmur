<?php

use Arttecs\Murmur\Contracts\EventLog;
use Arttecs\Murmur\MurmurManager;
use Arttecs\Murmur\MurmurServiceProvider;
use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\Log\MemoryEventLog;
use Arttecs\Murmur\Tests\Support\MetricsTestServiceProvider;
use Illuminate\Support\ServiceProvider;
use Orchestra\Testbench\Foundation\Application as Testbench;
use React\Promise\PromiseInterface;
use Symfony\Component\Console\Input\ArgvInput;

require dirname(__DIR__, 2).'/vendor/autoload.php';

/** @internal */
class ServeWorkersTestServiceProvider extends ServiceProvider
{
    public function boot(MurmurManager $manager): void
    {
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
            touch(getenv('MURMUR_TEST_WORKERS').'/pid-'.getmypid());
        });
    }
}

$app = Testbench::create(options: ['extra' => ['providers' => [MurmurServiceProvider::class, ServeWorkersTestServiceProvider::class, MetricsTestServiceProvider::class]]]);

exit($app->handleCommand(new ArgvInput));
