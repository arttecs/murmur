<?php

use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\EventId;

it('preserves the assigned identifier and event when copying an exclusion', function () {
    $id = new EventId(1, 0);
    $event = new Event('news', 'updated', 7, $id);
    $except = str_repeat('a', 32);
    $copy = $event->withExcept($except);
    $newId = new EventId(2, 0);

    expect($copy->withId($newId))->toEqual(new Event('news', 'updated', 7, $newId, $except));
    expect($event->except)->toBeNull();
    expect($copy->withExcept(null))->toEqual($event);
    expect(fn () => $copy->withExcept('bad'))->toThrow(InvalidArgumentException::class);
});

it('preserves a tab exclusion in event copies and rejects malformed suffixes', function () {
    $id = new EventId(1, 0);
    $base = str_repeat('a', 32);
    $event = new Event('news', 'updated');
    $copy = $event->withExcept("$base.0123456789abcdef")->withId($id);

    expect($copy->except)->toBe("$base.0123456789abcdef")
        ->and($copy->withExcept(null)->except)->toBeNull()
        ->and(fn () => $event->withExcept("$base.0123456789abcdeF"))->toThrow(InvalidArgumentException::class);
});

it('skips only the connection targeted by a plain exclusion', function () {
    $id = str_repeat('a', 32);
    $event = new Event('news', 'updated', except: $id);

    expect($event->excludes($id))->toBeTrue()
        ->and($event->excludes(str_repeat('b', 32)))->toBeFalse()
        ->and($event->withExcept("$id.0123456789abcdef")->excludes($id))->toBeFalse()
        ->and($event->withExcept(null)->excludes($id))->toBeFalse();
});
