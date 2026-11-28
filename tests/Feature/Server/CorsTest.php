<?php

use Arttecs\Murmur\Tests\Support\ServerHarness;
use Arttecs\Murmur\Tests\Support\SseReader;
use React\Http\Browser;

use function React\Async\await;

it('answers preflight for /sse and /sse/subscriptions', function (string $path) {
    $h = ServerHarness::start(['allowedOrigins' => ['https://app.test']]);
    $response = await((new Browser)->withRejectErrorResponse(false)->request('OPTIONS', $h->url($path), ['Origin' => 'https://app.test']));

    expect($response->getStatusCode())->toBe(204)
        ->and($response->getHeaderLine('Access-Control-Allow-Origin'))->toBe('https://app.test')
        ->and($response->getHeaderLine('Access-Control-Allow-Methods'))->toBe('GET, POST')
        ->and($response->getHeaderLine('Access-Control-Allow-Headers'))->toBe('Authorization, Content-Type, Last-Event-ID')
        ->and($response->getHeaderLine('Access-Control-Max-Age'))->toBe('600')
        ->and($response->getHeaderLine('Vary'))->toBe('Origin');
})->with(['/sse', '/sse/subscriptions']);

it('refuses an unlisted origin with origin_not_allowed', function (string $method, string $origin) {
    $h = ServerHarness::start(['publicOrigin' => 'https://app.test']);
    $response = await((new Browser)->withRejectErrorResponse(false)->request($method, $h->url('/sse?topics=news'), ['Origin' => $origin]));

    expect($response->getStatusCode())->toBe(403)
        ->and($response->getHeaderLine('Content-Type'))->toBe('application/json')
        ->and((string) $response->getBody())->toBe('{"error":"origin_not_allowed"}');
})->with([['OPTIONS', 'https://other.test'], ['POST', 'https://other.test'], ['GET', 'https://other.test'], ['POST', 'null']]);

it('accepts the public origin with an empty allowlist', function () {
    $h = ServerHarness::start(['publicOrigin' => 'https://app.test']);
    $r = $h->postStream('{"topics":["news"]}', ['Origin' => 'https://app.test']);

    expect($r->status())->toBe(200)
        ->and($r->header('Access-Control-Allow-Origin'))->toBe('https://app.test');
});

it('keeps accepting GET without an Origin header', function () {
    $r = SseReader::open(ServerHarness::start()->url('/sse?topics=news'));

    expect($r->status())->toBe(200)
        ->and($r->header('Access-Control-Allow-Origin'))->toBeNull();
});
