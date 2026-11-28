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

it('accepts the public origin with an empty allowlist', function (string $method) {
    $h = ServerHarness::start(['publicOrigin' => 'https://app.test']);
    $headers = ['Origin' => 'https://app.test'];
    $r = $method === 'GET'
        ? SseReader::open($h->url('/sse?topics=news'), $headers)
        : $h->postStream('{"topics":["news"]}', $headers);

    expect($r->status())->toBe(200)
        ->and($r->header('Access-Control-Allow-Origin'))->toBe('https://app.test');
})->with(['GET', 'POST']);

it('keeps accepting GET without an Origin header', function () {
    $r = SseReader::open(ServerHarness::start()->url('/sse?topics=news'));

    expect($r->status())->toBe(200)
        ->and($r->header('Access-Control-Allow-Origin'))->toBeNull();
});

it('exposes retry and protocol headers on cross-origin SSE responses', function () {
    $h = ServerHarness::start(['allowedOrigins' => ['https://app.test']]);
    $reader = $h->postStream('{"topics":["news"]}', ['Origin' => 'https://app.test']);

    expect($reader->header('Access-Control-Expose-Headers'))->toBe('Retry-After, X-Murmur-Protocol');
});

it('answers preflight with a wildcard allowlist or without an origin', function (array $allowlist, array $headers, string $allowOrigin, array $vary) {
    $h = ServerHarness::start(['allowedOrigins' => $allowlist]);
    $response = await((new Browser)->request('OPTIONS', $h->url('/sse'), $headers));

    expect($response->getStatusCode())->toBe(204)
        ->and($response->getHeaderLine('Access-Control-Allow-Origin'))->toBe($allowOrigin)
        ->and($response->getHeader('Vary'))->toBe($vary);
})->with([
    'wildcard' => [['*'], ['Origin' => 'https://app.test'], '*', []],
    'no origin' => [['https://app.test'], [], '', ['Origin']],
]);

it('keeps CORS headers and counts rejected POST subscriptions', function (int $status, string $body) {
    $h = ServerHarness::start(['allowedOrigins' => ['https://app.test']]);
    $reader = $h->postStream($body, ['Origin' => 'https://app.test']);

    expect($reader->status())->toBe($status)
        ->and($reader->header('Access-Control-Allow-Origin'))->toBe('https://app.test')
        ->and($reader->header('Vary'))->toBe('Origin')
        ->and($h->metrics()->value('murmur_connections_rejected_total', ['status' => (string) $status]))->toBe(1);
})->with([
    [400, '{}'],
    [401, '{"topics":["private-news"]}'],
    [413, str_repeat('x', 65537)],
]);

it('disables the subscription change route and its preflight together', function (string $method) {
    $h = ServerHarness::start(['liveSubscriptions' => false]);
    $response = await((new Browser)->withRejectErrorResponse(false)->request($method, $h->url('/sse/subscriptions')));

    expect($response->getStatusCode())->toBe(404);
})->with(['OPTIONS', 'POST']);
