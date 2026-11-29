<?php

use Arttecs\Murmur\Tests\Support\ServerHarness;
use Arttecs\Murmur\Tests\Support\SseReader;

it('delivers a server-set tab marker only to streams sharing the matching ID', function (array $destination) {
    $h = ServerHarness::start(['presence' => false]);
    $id = str_repeat('a', 32);
    $tab = '0123456789abcdef';
    $data = ['except_tab' => 'publisher'];
    $sender = SseReader::open($h->url('/sse?topics=news&connection='.$id));
    $sibling = SseReader::open($h->url('/sse?topics=news&connection='.$id));
    $other = SseReader::open($h->url('/sse?topics=news'));
    $sender->start(onConnected: function (array $frame): void {
        expect(json_decode($frame['data'], true)['capabilities'])->toContain('tab-exclusion');
    });
    $sibling->start();
    $other->start();

    foreach ([['except' => "$id.$tab"], ['except' => str_repeat('b', 32).".$tab"], ['except' => $id], []] as $index => $exclusion) {
        $response = $h->rawPublish(json_encode($destination + $exclusion + [
            'event' => "update-$index", 'data' => $data, 'except_tab' => 'publisher',
        ], JSON_THROW_ON_ERROR));
        expect($response->getStatusCode())->toBe(202);
    }

    foreach ([$sender, $sibling, $other] as $reader) {
        $expected = $reader === $other ? [0, 1, 2, 3] : [0, 1, 3];
        foreach ($expected as $index) {
            $frame = $reader->next();
            $marker = $index === 0 && $reader !== $other ? ['except_tab' => $tab] : [];
            expect($frame['event'])->toBe("update-$index")
                ->and(json_decode($frame['data'], true))->toBe(['topic' => 'news', 'data' => $data] + $marker);
        }
    }

    expect($h->rawPublish(json_encode($destination + ['event' => 'invalid', 'except' => "$id.BAD"], JSON_THROW_ON_ERROR))
        ->getStatusCode())->toBe(422);
})->with([
    'single' => [['topic' => 'news']],
    'batch' => [['topics' => ['news', 'updates']]],
]);

it('replays a marked event only to the matching connection and still skips plain exclusions', function () {
    $h = ServerHarness::start();
    $id = str_repeat('a', 32);
    $tab = '0123456789abcdef';
    $cursor = json_decode((string) $h->publish('news', 'before')->getBody(), true)['id'];
    $ids = [];

    foreach (['tab' => "$id.$tab", 'plain' => $id] as $name => $except) {
        $response = $h->rawPublish(json_encode(['topic' => 'news', 'event' => $name, 'except' => $except], JSON_THROW_ON_ERROR));
        expect($response->getStatusCode())->toBe(202);
        $ids[$name] = json_decode((string) $response->getBody(), true)['id'];
    }
    $h->publish('news', 'after');

    foreach ([$id, str_repeat('b', 32)] as $connection) {
        $reader = SseReader::open($h->url('/sse?topics=news&connection='.$connection), ['Last-Event-ID' => $cursor]);
        $reader->start(replaying: true);
        $frame = $reader->next();
        expect($frame)->toMatchArray(['event' => 'tab', 'id' => $ids['tab']])
            ->and(json_decode($frame['data'], true))->toBe(
                ['topic' => 'news', 'data' => null] + ($connection === $id ? ['except_tab' => $tab] : []),
            );
        if ($connection !== $id) {
            expect($reader->next())->toMatchArray(['event' => 'plain', 'id' => $ids['plain']]);
        }
        expect($reader->next()['event'])->toBe('after');
        $reader->attached();
    }
});
