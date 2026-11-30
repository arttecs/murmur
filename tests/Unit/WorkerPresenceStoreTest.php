<?php

use Arttecs\Murmur\Server\Auth\Member;
use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\Log\ReplicaEventLog;
use Arttecs\Murmur\Server\Presence\PresenceFailure;
use Arttecs\Murmur\Server\Presence\WorkerPresenceStore;
use Arttecs\Murmur\Server\Process\Channel;
use Arttecs\Murmur\Server\Process\WorkerBus;
use React\EventLoop\StreamSelectLoop;
use React\Stream\ThroughStream;

use function React\Async\await;

it('accepts a worker snapshot only after its position is applied', function () {
    $input = new ThroughStream;
    $output = new ThroughStream;
    $log = new ReplicaEventLog(10);
    $bus = new WorkerBus(new Channel($input, $output), new StreamSelectLoop, $log);
    $store = new WorkerPresenceStore($bus, $log, 64, 1);
    $input->write(Channel::encode(['type' => 'reset', 'floor' => '1-0']));
    $request = null;
    $output->on('data', function (string $frame) use (&$request): void {
        $request = json_decode(explode("\n", $frame, 2)[0], true)['request'];
    });
    $reply = ['type' => 'presence_result', 'status' => 'joined', 'position' => '2-0', 'members' => ['{"id":"ada"}']];
    $early = $store->join('presence-room', 'entry', new Member('ada'));
    $input->write(Channel::encode($reply + ['request' => $request]));
    expect(fn () => await($early))->toThrow(RuntimeException::class, 'applied presence snapshot');

    $input->write(Channel::encode(['type' => 'batch', 'topics' => ['presence-room'], 'name' => 'murmur.presence.joined',
        'ids' => ['2-0'], 'data' => '{"id":"ada"}']));
    $retry = $store->join('presence-room', 'entry', new Member('ada'));
    $input->write(Channel::encode($reply + ['request' => $request]));
    $snapshot = await($retry);
    expect((string) $snapshot->position)->toBe('2-0')->and($snapshot->members[0]->id)->toBe('ada');
});

it('fails a join when the outbound pipe has no space and skips a leave for unsent entries', function () {
    $input = new ThroughStream;
    $pipe = new ThroughStream;
    $frames = [];
    $pipe->on('data', function (string $frame) use (&$frames): void {
        $frames[] = json_decode($frame, true)['type'];
    });
    $pipe->pause();
    $channel = new Channel($input, $pipe);
    $log = new ReplicaEventLog(10);
    $store = new WorkerPresenceStore(new WorkerBus($channel, new StreamSelectLoop, $log, outboundBytes: 1), $log, 64, 1);
    $channel->send(['type' => 'filler']);

    expect(fn () => await($store->join('presence-room', 'entry', new Member('ada'))))->toThrow(RuntimeException::class)
        ->and(await($store->leave('presence-room', 'entry')))->toBeNull();
    $pipe->resume();
    expect($frames)->toBe(['filler']);
});

it('times out missing snapshots and retries an unacknowledged leave by entry', function () {
    $loop = new StreamSelectLoop;
    $input = new ThroughStream;
    $output = new ThroughStream;
    $log = new ReplicaEventLog(10);
    $bus = new class(new Channel($input, $output), $loop, $log) extends WorkerBus
    {
        protected const PUBLISH_TIMEOUT = 0.01;
    };
    $store = new WorkerPresenceStore($bus, $log, 64, 1);
    $requests = [];
    $respond = false;
    $output->on('data', function (string $frame) use ($input, &$requests, &$respond): void {
        $request = json_decode(explode("\n", $frame, 2)[0], true);
        $requests[] = $request;
        if ($respond) {
            $input->write(Channel::encode(['type' => 'presence_result', 'status' => 'left', 'request' => $request['request']]));
        }
    });

    $failure = null;
    $join = $store->join('presence-room', 'entry', new Member('ada'));
    $join->catch(function (RuntimeException $error) use (&$failure): void {
        $failure = $error;
    });
    $loop->run();
    expect($failure)->toBeInstanceOf(RuntimeException::class);

    $leaveFailure = null;
    $store->leave('presence-room', 'entry')->catch(function (RuntimeException $error) use (&$leaveFailure): void {
        $leaveFailure = $error;
    });
    $loop->run();
    expect($leaveFailure)->toBeInstanceOf(RuntimeException::class);

    $respond = true;
    expect(await($store->leave('presence-room', 'entry')))->toBeNull()
        ->and(await($store->leave('presence-room', 'entry')))->toBeNull()
        ->and(array_column($requests, 'type'))->toBe(['presence_join', 'presence_leave', 'presence_leave'])
        ->and(array_column($requests, 'entry'))->toBe(['entry', 'entry', 'entry']);
});

it('rejects oversized snapshots and fails its heartbeat when the channel closes', function () {
    $input = new ThroughStream;
    $output = new ThroughStream;
    $log = new ReplicaEventLog(10);
    $bus = new WorkerBus(new Channel($input, $output), new StreamSelectLoop, $log);
    $store = new WorkerPresenceStore($bus, $log, 64, 1);
    $input->write(Channel::encode(['type' => 'reset', 'floor' => '1-0']));
    $input->write(Channel::encode(['type' => 'batch', 'topics' => ['presence-room'], 'name' => 'murmur.presence.joined',
        'ids' => ['2-0'], 'data' => '{"id":"ada"}']));
    $output->on('data', function (string $frame) use ($input): void {
        $request = json_decode(explode("\n", $frame, 2)[0], true);
        $input->write(Channel::encode(['type' => 'presence_result', 'request' => $request['request'],
            'status' => 'joined', 'position' => '2-0', 'members' => ['{"id":"ada"}', '{"id":"ben"}']]));
    });
    expect(fn () => await($store->join('presence-room', 'entry', new Member('ada'))))->toThrow(RuntimeException::class)
        ->and(await($store->heartbeat()))->toBe('worker-channel');
    $input->close();
    expect(fn () => await($store->heartbeat()))->toThrow(RuntimeException::class, 'channel closed');
});

it('keeps publish and presence request slots independent', function (bool $fillPresence) {
    $input = new ThroughStream;
    $output = new ThroughStream;
    $bus = new WorkerBus(new Channel($input, $output), new StreamSelectLoop, new ReplicaEventLog(10));
    $publish = fn () => $bus->publish([new Event('news', 'update', true)]);
    $presence = fn () => $bus->presence(['type' => 'presence_leave', 'topic' => 'presence-room', 'entry' => 'entry']);
    $requests = [];
    $output->on('data', function (string $frame) use (&$requests): void {
        $requests[] = json_decode(explode("\n", $frame, 2)[0], true)['type'];
    });
    foreach (range(1, 2049) as $index) {
        $fillPresence ? $presence() : $publish();
    }
    $fillPresence ? $publish() : $presence();
    expect($requests)->toHaveCount(2049)->and(end($requests))->toBe($fillPresence ? 'publish' : 'presence_leave');
    $input->close();
})->with([true, false]);

it('keeps ownership after a refused leave and treats an acknowledgement overtaken by a reset as applied', function () {
    $input = new ThroughStream;
    $output = new ThroughStream;
    $log = new ReplicaEventLog(10);
    $bus = new WorkerBus(new Channel($input, $output), new StreamSelectLoop, $log);
    $store = new WorkerPresenceStore($bus, $log, 64, 10);
    $input->write(Channel::encode(['type' => 'reset', 'floor' => '1-0']));
    $input->write(Channel::encode(['type' => 'batch', 'topics' => ['presence-room'], 'name' => 'murmur.presence.joined',
        'ids' => ['2-0'], 'data' => '{"id":"ada"}']));
    $replies = [['status' => 'joined', 'position' => '2-0', 'members' => ['{"id":"ada"}']], ['status' => 'unavailable'], ['status' => 'retry']];
    $sent = [];
    $output->on('data', function (string $frame) use ($input, &$replies, &$sent): void {
        $request = json_decode(explode("\n", $frame, 2)[0], true);
        $sent[] = $request['type'];
        $input->write(Channel::encode(array_shift($replies) + ['type' => 'presence_result', 'request' => $request['request']]));
    });

    await($store->join('presence-room', 'entry', new Member('ada')));
    expect(fn () => await($store->leave('presence-room', 'entry')))->toThrow(RuntimeException::class);
    await($store->leave('presence-room', 'entry'));
    await($store->leave('presence-room', 'entry'));
    expect($sent)->toBe(['presence_join', 'presence_leave', 'presence_leave']);
});

it('keeps ownership when a presence refresh is refused or must retry', function (string $status, bool $refresh) {
    $input = new ThroughStream;
    $output = new ThroughStream;
    $log = new ReplicaEventLog(10);
    $bus = new WorkerBus(new Channel($input, $output), new StreamSelectLoop, $log);
    $store = new WorkerPresenceStore($bus, $log, 64, 10);
    $input->write(Channel::encode(['type' => 'reset', 'floor' => '1-0']));
    $input->write(Channel::encode(['type' => 'batch', 'topics' => ['presence-room'], 'name' => 'murmur.presence.joined',
        'ids' => ['2-0'], 'data' => '{"id":"ada"}']));
    $replies = [
        ...($refresh ? [['status' => 'joined', 'position' => '2-0', 'members' => ['{"id":"ada"}']]] : []),
        ['status' => $status],
        ['status' => 'left'],
    ];
    $sent = [];
    $output->on('data', function (string $frame) use ($input, &$replies, &$sent): void {
        $request = json_decode(explode("\n", $frame, 2)[0], true);
        $sent[] = $request['type'];
        $input->write(Channel::encode(array_shift($replies) + ['type' => 'presence_result', 'request' => $request['request']]));
    });

    if ($refresh) {
        await($store->join('presence-room', 'entry', new Member('ada')));
    }
    if ($status === 'retry') {
        expect(await($store->join('presence-room', 'entry', new Member('ada'))))->toBe(PresenceFailure::Retry);
    } else {
        expect(fn () => await($store->join('presence-room', 'entry', new Member('ada'))))->toThrow(RuntimeException::class);
    }
    await($store->leave('presence-room', 'entry'));
    expect($sent)->toBe($refresh ? ['presence_join', 'presence_join', 'presence_leave'] : ['presence_join', 'presence_leave']);
})->with([['unavailable', true], ['retry', true], ['retry', false]]);
