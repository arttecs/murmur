<?php

namespace Arttecs\Murmur\Tests\Feature\Conformance;

use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\Log\MemoryEventLog;
use Arttecs\Murmur\Server\Log\ReplicaEventLog;
use Arttecs\Murmur\Testing\EventLogConformanceTestCase;
use React\EventLoop\LoopInterface;

/** Verify replay parity using supervisor-assigned IDs. */
class ReplicaEventLogTest extends EventLogConformanceTestCase
{
    /** Seed the replica and replicate every append made by the conformance suite. */
    protected function createEventLog(int $capacity, LoopInterface $loop): array
    {
        $log = new MemoryEventLog($capacity);

        $replica = new ReplicaEventLog($capacity);
        $replica->initialize($log->retainedFloor());
        $replica->finishBootstrap();
        $log->subscribe($replica->apply(...));

        return [$replica, fn (Event $event): EventId => $log->append($event)->id];
    }

    /** Preserve the exact retained floor, tail, and ordered replay after bootstrapping. */
    public function test_bootstrap_preserves_replay_after_trimming(): void
    {
        $log = new MemoryEventLog(3);
        $ids = [];
        foreach (['news', 'sports', 'news', 'sports', 'news'] as $topic) {
            $ids[] = $log->append(new Event($topic, 'update', (object) ['0' => $topic]))->id;
        }

        $replica = new ReplicaEventLog(3);
        $ready = false;
        $replica->ready()->then(function () use (&$ready): void {
            $ready = true;
        });
        [$floor, $events] = $log->snapshot();
        $replica->initialize($floor);
        foreach ($events as $event) {
            $replica->apply($event);
        }
        self::assertFalse($ready);
        self::assertFalse($replica->healthy());
        $replica->finishBootstrap();
        self::assertTrue($ready);
        self::assertTrue($replica->healthy());
        $replica->apply($event);
        $replica->apply((new Event('news', 'older'))->withId($ids[0]));
        $replica->apply(new Event('news', 'unassigned'));

        foreach ($ids as $after) {
            foreach ([[], ['news'], ['sports', 'news']] as $topics) {
                $log->since($after, $topics, 3)->then(function ($expected) use ($replica, $after, $topics): void {
                    $replica->since($after, $topics, 3)->then(fn ($actual) => self::assertEquals($expected, $actual));
                });
            }
        }
    }
}
