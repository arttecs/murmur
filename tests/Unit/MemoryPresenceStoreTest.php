<?php

use Arttecs\Murmur\Server\Auth\Member;
use Arttecs\Murmur\Server\Log\MemoryEventLog;
use Arttecs\Murmur\Server\Presence\MemoryPresenceStore;
use Arttecs\Murmur\Server\Presence\PresenceFailure;

it('keeps the first member info until the last entry leaves', function () {
    $log = new MemoryEventLog;
    $events = [];
    $log->subscribe(function ($event) use (&$events): void {
        $events[] = $event;
    });
    $store = new MemoryPresenceStore($log, 1);
    $first = React\Async\await($store->join('presence-room', 'n.a', new Member('42', 'Old')));
    $duplicate = React\Async\await($store->join('presence-room', 'm.b', new Member('42', 'New')));
    React\Async\await($store->leave('presence-room', 'n.a'));
    $refresh = React\Async\await($store->join('presence-room', 'm.b', new Member('42', 'New')));
    $full = React\Async\await($store->join('presence-room', 'm.c', new Member('43')));
    React\Async\await($store->leave('presence-room', 'm.b'));
    $rejoin = React\Async\await($store->join('presence-room', 'm.b', new Member('42', 'New')));

    expect($duplicate->position)->toEqual($first->position)
        ->and($refresh)->toEqual($first)
        ->and($full)->toBe(PresenceFailure::Full)
        ->and($rejoin->members[0]->info)->toBe('New');
    expect(array_column($events, 'name'))->toBe(['murmur.presence.joined', 'murmur.presence.left', 'murmur.presence.joined']);
    expect($first->position)->toEqual($events[0]->id)
        ->and($rejoin->position)->toEqual($events[2]->id);
});
