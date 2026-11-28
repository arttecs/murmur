<?php

namespace Arttecs\Murmur\Tests\Feature\Conformance;

use Arttecs\Murmur\Contracts\SubscriptionRelay;
use Arttecs\Murmur\Server\Relay\RedisSubscriptionRelay;
use Arttecs\Murmur\Testing\SubscriptionRelayConformanceTestCase;
use Clue\React\Redis\Factory;
use Throwable;

class RedisSubscriptionRelayTest extends SubscriptionRelayConformanceTestCase
{
    protected string $url;

    protected string $prefix;

    protected function setUp(): void
    {
        parent::setUp();
        $this->url = getenv('MURMUR_TEST_REDIS_URL') ?: 'redis://127.0.0.1:6379';
        $this->prefix = 'murmur:test:'.bin2hex(random_bytes(16));
        $client = (new Factory($this->loop))->createLazyClient($this->url);

        try {
            $this->await($client->ping());
        } catch (Throwable $error) {
            if (getenv('CI') !== false) {
                throw $error;
            }

            $this->markTestSkipped('Redis is unreachable.');
        } finally {
            $client->close();
        }
    }

    protected function makeRelay(): SubscriptionRelay
    {
        return new RedisSubscriptionRelay($this->url, $this->prefix, $this->loop);
    }
}
