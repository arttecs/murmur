<?php

namespace Arttecs\Murmur\Testing;

use Arttecs\Murmur\Contracts\SubscriptionRelay;
use PHPUnit\Framework\TestCase;

use function React\Promise\all;
use function React\Promise\Timer\sleep;

/** Verify routing, deadlines and cleanup for a subscription relay. */
abstract class SubscriptionRelayConformanceTestCase extends TestCase
{
    use AwaitsPromises;

    /** Relays to close before releasing the fixture loop. */
    protected array $relays = [];

    /** Create an endpoint sharing this test's transport and loop. */
    abstract protected function makeRelay(): SubscriptionRelay;

    /** Verify that concurrent requests are routed and correlated independently. */
    public function test_routes_concurrent_requests_to_the_addressed_node(): void
    {
        $sender = $this->endpoint('a');
        $this->endpoint('b');
        $this->endpoint('c');
        self::assertSame([['b', 1], ['c', 2], ['b', 3]], $this->await(all([
            $sender->send(str_repeat('b', 16), [1], 1),
            $sender->send(str_repeat('c', 16), [2], 1),
            $sender->send(str_repeat('b', 16), [3], 1),
        ])));
    }

    /** Verify that an absent listener resolves before the deadline. */
    public function test_resolves_immediately_for_an_absent_listener(): void
    {
        $sender = $this->endpoint('a');
        $start = hrtime(true);
        self::assertNull($this->await($sender->send(str_repeat('b', 16), [], 1)));
        self::assertLessThan(0.5, (hrtime(true) - $start) / 1e9);
    }

    /** Verify that a lost reply waits for its deadline. */
    public function test_times_out_when_a_listener_cannot_reply(): void
    {
        $sender = $this->endpoint('a');
        $this->endpoint('b', fn () => throw new \RuntimeException('No reply'));
        $start = hrtime(true);
        self::assertNull($this->await($sender->send(str_repeat('b', 16), [], 0.05)));
        self::assertGreaterThanOrEqual(0.045, (hrtime(true) - $start) / 1e9);
    }

    /** Verify that closing settles outgoing requests and disables delivery. */
    public function test_close_settles_pending_requests_and_stops_delivery(): void
    {
        $sender = $this->endpoint('a');
        $receiver = $this->endpoint('b');
        $pending = $sender->send(str_repeat('b', 16), [1], 2);
        $sender->close();
        self::assertNull($this->await($pending));
        self::assertFalse($sender->healthy());
        self::assertNull($this->await($receiver->send(str_repeat('a', 16), [2], 1)));
        $receiver->close();

        $start = hrtime(true);
        $this->loop->run();
        self::assertLessThan(0.5, (hrtime(true) - $start) / 1e9);
    }

    /** Start an endpoint and wait for its listener. */
    protected function endpoint(string $name, ?callable $handler = null): SubscriptionRelay
    {
        $this->relays[] = $relay = $this->makeRelay();
        $relay->listen(str_repeat($name, 16), $handler ?? fn (array $request): array => [$name, ...$request]);

        for ($attempt = 0; ! $relay->healthy() && $attempt < 100; $attempt++) {
            $this->await(sleep(0.01, $this->loop));
        }

        self::assertTrue($relay->healthy());

        return $relay;
    }

    /** Close every endpoint even after a failed assertion. */
    protected function tearDown(): void
    {
        foreach ($this->relays as $relay) {
            $relay->close();
        }

        parent::tearDown();
    }
}
