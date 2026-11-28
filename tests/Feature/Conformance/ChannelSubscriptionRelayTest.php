<?php

namespace Arttecs\Murmur\Tests\Feature\Conformance;

use Arttecs\Murmur\Contracts\SubscriptionRelay;
use Arttecs\Murmur\Server\Log\MemoryEventLog;
use Arttecs\Murmur\Server\Process\Channel;
use Arttecs\Murmur\Server\Process\Sequencer;
use Arttecs\Murmur\Server\Relay\ChannelSubscriptionRelay;
use Arttecs\Murmur\Testing\SubscriptionRelayConformanceTestCase;
use React\Stream\ThroughStream;

/** Run the relay contract through the real sequencer and JSON frames. */
class ChannelSubscriptionRelayTest extends SubscriptionRelayConformanceTestCase
{
    /** Router for all endpoints in one case. */
    protected ?Sequencer $sequencer = null;

    /** Connect an endpoint to the supervisor with two in-process streams. */
    protected function makeRelay(): SubscriptionRelay
    {
        $this->sequencer ??= new Sequencer(new MemoryEventLog, 100, 65_536);
        $input = new ThroughStream;
        $output = new ThroughStream;
        $worker = new Channel($input, $output);
        $supervisor = new Channel($output, $input);
        $id = $this->sequencer->attach($supervisor, static function (): never {
            throw new \RuntimeException('Unexpected output overflow');
        });
        $supervisor->receive(fn ($message) => $this->sequencer->receive($id, $message));
        $relay = new ChannelSubscriptionRelay($worker, $this->loop);
        $worker->receive($relay->receive(...));

        return $relay;
    }
}
