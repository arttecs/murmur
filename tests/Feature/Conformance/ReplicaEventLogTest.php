<?php

namespace Arttecs\Murmur\Tests\Feature\Conformance;

use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\EventIdGenerator;
use Arttecs\Murmur\Server\Log\MemoryEventLog;
use Arttecs\Murmur\Server\Log\ReplicaEventLog;
use Arttecs\Murmur\Server\Process\BatchLog;
use Arttecs\Murmur\Server\Process\Channel;
use Arttecs\Murmur\Testing\EventLogConformanceTestCase;
use React\EventLoop\LoopInterface;
use React\Stream\ThroughStream;

use function React\Async\await;

/** Verify replay parity using supervisor-assigned IDs and the real framing. */
class ReplicaEventLogTest extends EventLogConformanceTestCase
{
    /** Replicate every publish made by the conformance suite. */
    protected function createEventLog(int $capacity, LoopInterface $loop): array
    {
        $log = new BatchLog($capacity);
        $replica = new ReplicaEventLog($capacity);
        $pipe = $this->replicaPipe($replica);
        [, $floor] = $log->start();
        $replica->reset(EventId::tryParse($floor));
        $replica->finishBootstrap();

        return [$replica, function (Event $event) use ($log, $pipe): EventId {
            $ids = $log->append([
                'topics' => [$event->topic], 'name' => $event->name, 'except' => $event->except,
                'data' => json_encode($event->data, JSON_THROW_ON_ERROR | JSON_PRESERVE_ZERO_FRACTION),
            ]);
            $pipe->write($log->frame($log->head() - 1));

            return EventId::tryParse($ids[0]);
        }];
    }

    /** Preserve replay, tail and floor when trimming crosses the middle of a batch. */
    public function test_bootstrap_preserves_replay_after_trimming(): void
    {
        $clock = static fn () => 10;
        $memory = new MemoryEventLog(4, new EventIdGenerator($clock));
        $log = new BatchLog(4, new EventIdGenerator($clock));
        $ids = [new EventId(10, 0)];
        $data = (object) ['0' => "日\n本", 'value' => 1.0];
        foreach ([['news'], ['news', 'sports', 'extra'], ['sports', 'news']] as $topics) {
            $batchIds = $log->append(['topics' => $topics, 'name' => 'update', 'data' => json_encode($data, JSON_THROW_ON_ERROR | JSON_PRESERVE_ZERO_FRACTION | JSON_UNESCAPED_UNICODE)]);
            foreach ($topics as $index => $topic) {
                $id = $memory->append(new Event($topic, 'update', $data))->id;
                self::assertSame((string) $id, $batchIds[$index]);
                $ids[] = $id;
            }
        }
        $ids[] = new EventId(100, 0);

        $replica = new ReplicaEventLog(4);
        $pipe = $this->replicaPipe($replica);
        [$oldest, $floor] = $log->start();
        self::assertSame(1, $oldest);
        self::assertSame((string) $ids[1], $floor);
        $replica->reset(EventId::tryParse($floor));
        for ($position = $oldest; $position < $log->head(); $position++) {
            $pipe->write($log->frame($position));
        }
        self::assertFalse($replica->healthy());
        $replica->finishBootstrap();
        self::assertTrue($replica->healthy());

        foreach ($ids as $after) {
            foreach ([[], ['news'], ['sports', 'news', 'extra']] as $topics) {
                self::assertEquals(await($memory->since($after, $topics, 4)), await($replica->since($after, $topics, 4)));
            }
        }
        $events = await($replica->since($ids[2], ['sports', 'news', 'extra'], 4))->events;
        self::assertSame($events[0]->data, $events[1]->data);
        self::assertSame(1.0, $events[0]->data->value);
    }

    /** Connect a replica to the wire decoder. */
    protected function replicaPipe(ReplicaEventLog $replica): ThroughStream
    {
        $pipe = new ThroughStream;
        (new Channel($pipe, new ThroughStream))->receive($replica->applyBatch(...));

        return $pipe;
    }
}
