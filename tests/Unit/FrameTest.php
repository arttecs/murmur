<?php

use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\Sse\Frame;

it('rejects event names with line breaks', function () {
    new Event('news', "bad\nname");
})->throws(InvalidArgumentException::class);

it('rejects event names with a trailing line break', function () {
    new Event('news', "bad\n");
})->throws(InvalidArgumentException::class);

it('encodes an event frame', function () {
    $event = new Event('private-orders.1', 'OrderShipped', ['id' => 1], new EventId(1732360000000, 4));
    expect(Frame::event($event))->toBe(
        "id: 1732360000000-4\nevent: OrderShipped\ndata: {\"topic\":\"private-orders.1\",\"data\":{\"id\":1}}\n\n"
    );
});

it('keeps multi-line payloads on a single data line', function () {
    $frame = Frame::event(new Event('news', 'note', ['text' => "a\nb"], new EventId(1, 0)));
    expect(substr_count($frame, "\n"))->toBe(4);
});

it('encodes control frames', function () {
    expect(Frame::comment())->toBe(": ping\n\n");
    expect(Frame::retry(3000))->toBe("retry: 3000\n\n");
    expect(Frame::gap())->toBe("event: murmur.gap\ndata: {}\n\n");
});

it('rejects invalid topics', function () {
    new Event('a b', 'x');
})->throws(InvalidArgumentException::class);

it('copies an event with an id', function () {
    $event = (new Event('news', 'x', ['a' => 1]))->withId(new EventId(7, 2));

    expect((string) $event->id)->toBe('7-2');
    expect($event->topic)->toBe('news');
    expect($event->data)->toBe(['a' => 1]);
});

it('omits the id line for an event without an id', function () {
    expect(Frame::event(new Event('news', 'x')))->toBe("event: x\ndata: {\"topic\":\"news\",\"data\":null}\n\n");
});

it('keeps comments on a single line', function () {
    expect(Frame::comment("a\nb"))->toBe(": a b\n\n");
});

it('announces the post capability and an optional control credential', function () {
    $id = str_repeat('a', 32);

    expect(Frame::connected($id, 20))->toBe("event: murmur.connected\ndata: {\"connection_id\":\"{$id}\",\"protocol\":1,\"capabilities\":[\"post\",\"tab-exclusion\"],\"heartbeat\":20}\n\n")
        ->and(Frame::connected($id, 20, 'credential'))->toBe("event: murmur.connected\ndata: {\"connection_id\":\"{$id}\",\"protocol\":1,\"capabilities\":[\"post\",\"tab-exclusion\"],\"heartbeat\":20,\"control\":\"credential\"}\n\n");
});
