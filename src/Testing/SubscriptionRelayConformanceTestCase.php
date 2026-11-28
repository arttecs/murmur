<?php

namespace Arttecs\Murmur\Testing;

use Arttecs\Murmur\Contracts\SubscriptionRelay;
use Arttecs\Murmur\Server\Relay\RelayEnvelope;
use PHPUnit\Framework\TestCase;
use React\Promise\Deferred;
use RuntimeException;

use function React\Promise\all;
use function React\Promise\Timer\sleep;

/** Verify routing, deadlines and cleanup for a subscription relay. */
abstract class SubscriptionRelayConformanceTestCase extends TestCase
{
    use AwaitsPromises;

    /** @var list<SubscriptionRelay> Relays to close before releasing the fixture loop. */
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

    /** Preserve JSON payload types and deliver to the addressed listener only. */
    public function test_round_trips_json_types_without_delivering_to_another_node(): void
    {
        $sender = $this->endpoint('a');
        $this->endpoint('b', fn (array $request): array => $request);
        $unexpected = [];
        $this->endpoint('c', function (array $request) use (&$unexpected): array {
            $unexpected[] = $request;

            return [];
        });

        $payload = ['number' => 42, 'nested' => [[null, 'Olá']]];
        self::assertSame($payload, $this->await($sender->send(str_repeat('b', 16), $payload, 1)));
        $this->await(sleep(0.01, $this->loop));
        self::assertSame([], $unexpected);
    }

    /** Preserve nested member JSON byte for byte in a signed request. */
    public function test_round_trips_a_signed_presence_member(): void
    {
        $sender = $this->endpoint('a');
        $envelope = new RelayEnvelope(str_repeat('k', 32));
        $from = str_repeat('a', 16);
        $to = str_repeat('b', 16);
        $member = '{"id":"42","info":{"z":[{"b":3,"a":1}],"a":{}}}';
        $payload = ['topics' => ['presence-room'], 'grants' => [['topics' => ['presence-room'], 'expires_at' => 100, 'member' => $member]]];
        $this->endpoint('b', fn (array $request) => $envelope->verifyRequest($to, $request));

        self::assertSame($payload, $this->await($sender->send($to, $envelope->request($from, $to, $payload), 1)));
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
        $this->endpoint('b', fn () => throw new RuntimeException('No reply'));
        $waiting = false;
        $this->loop->addTimer(0.025, function () use (&$waiting): void {
            $waiting = true;
        });
        self::assertNull($this->await($sender->send(str_repeat('b', 16), [], 0.05)));
        self::assertTrue($waiting);
    }

    /** Verify that closing settles outgoing requests and disables delivery. */
    public function test_close_settles_pending_requests_and_stops_delivery(): void
    {
        $sender = $this->endpoint('a');
        $received = new Deferred;
        $receiver = $this->endpoint('b', function () use ($received): never {
            $received->resolve(null);

            throw new RuntimeException('No reply');
        });
        $pending = $sender->send(str_repeat('b', 16), [1], 2);
        $this->await($received->promise());
        $start = hrtime(true);
        $sender->close();
        $sender->close();
        self::assertNull($this->await($pending));
        self::assertLessThan(0.5, (hrtime(true) - $start) / 1e9);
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
