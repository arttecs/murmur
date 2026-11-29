<?php

use Arttecs\Murmur\Server\Auth\Member;
use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\Http\Origin;
use Arttecs\Murmur\Server\ServerConfig;
use Arttecs\Murmur\Server\Sse\Frame;

it('rejects an invalid server setting and names it in the error', function (string $setting, int|float $value) {
    expect(fn () => new ServerConfig('test-secret-with-at-least-32-bytes', ...[$setting => $value]))
        ->toThrow(InvalidArgumentException::class, $setting);
})->with([
    ['backlog', 0],
    ['backlog', -1],
    ['backlog', 65536],
    ['port', 0],
    ['port', 65536],
    ['heartbeatSeconds', 0.0],
    ['loopLagThresholdMs', 0],
    ['heartbeatSeconds', INF],
    ['retryMs', -1],
    ['maxConnections', 0],
    ['maxSockets', 0],
    ['maxSockets', 899],
    ['maxTopicsPerConnection', 0],
    ['maxTopicsPerPublish', 0],
    ['maxPayloadBytes', 0],
    ['maxSubscriptionBytes', 0],
    ['maxBufferBytes', 0],
    ['presenceMaxMembers', 0],
    ['presenceMaxMemberBytes', 63],
    ['presenceMaxMemberBytes', 1000000],
    ['presenceLeaveGraceSeconds', -1],
    ['presenceLeaveGraceSeconds', INF],
    ['presenceLeaveGraceSeconds', 3601],
    ['maxReplayEvents', 0],
    ['requestTimeoutSeconds', 0.0],
    ['requestTimeoutSeconds', NAN],
    ['signatureToleranceSeconds', 0],
    ['shutdownGraceSeconds', 0.0],
    ['shutdownGraceSeconds', INF],
    ['shutdownSpreadSeconds', -0.1],
    ['shutdownSpreadSeconds', 5.0],
    ['shutdownSpreadSeconds', 6.0],
    ['shutdownSpreadSeconds', NAN],
    ['shutdownSpreadSeconds', INF],
]);

it('normalizes explicit default ports to browser origins while retaining non-default ports', function () {
    $config = new ServerConfig(str_repeat('x', 32), allowedOrigins: [
        'HTTPS://App.test:443',
        'http://app.test:80',
        'http://app.test:00443',
        'https://[0:0:0:0:0:0:0:1]:0443',
    ]);

    expect($config->allowedOrigins)->toBe([
        'https://app.test',
        'http://app.test',
        'http://app.test:443',
        'https://[::1]',
    ]);
});

it('accepts uppercase ASCII origins under a locale with a different case table', function () {
    $previous = setlocale(LC_CTYPE, '0');

    if (setlocale(LC_CTYPE, 'kk_KZ.PT154', 'zh_HK.Big5HKSCS') === false) {
        $this->markTestSkipped('None of the candidate locales are installed.');
    }

    try {
        expect(Origin::normalize('HTTPS://EXAMPLE.COM:443'))->toBe('https://example.com');
    } finally {
        setlocale(LC_CTYPE, $previous);
    }
});

it('normalizes the configured public origin', function () {
    expect(new ServerConfig('test-secret-with-at-least-32-bytes', publicOrigin: 'HTTPS://App.Test:443'))
        ->publicOrigin->toBe('https://app.test');
});

it('rejects an invalid configured public origin', function () {
    expect(fn () => new ServerConfig('test-secret-with-at-least-32-bytes', publicOrigin: 'https://app.test/path'))
        ->toThrow(InvalidArgumentException::class, 'publicOrigin');
});

it('defaults the subscription body limit to 32768 bytes', function () {
    expect(new ServerConfig('test-secret-with-at-least-32-bytes'))->maxSubscriptionBytes->toBe(32768);
});

it('rejects invalid live subscription limits', function (array $settings) {
    expect(fn () => new ServerConfig(str_repeat('x', 32), ...$settings))
        ->toThrow(InvalidArgumentException::class, array_key_first($settings));
})->with([
    [['subscriptionChangesPerMinute' => 0]],
    [['relayTimeoutSeconds' => 0.0]],
    [['relaySendsPerMinute' => 0]],
    [['relayTimeoutSeconds' => INF]],
    [['relayTimeoutSeconds' => NAN]],
    [['relayTimeoutSeconds' => -1.0]],
    [['subscriptionChangesPerMinute' => -1]],
]);

it('starts with default presence limits and a 64 KiB buffer', function () {
    expect(new ServerConfig(str_repeat('k', 32), maxBufferBytes: 65536))->presence->toBeTrue();
    expect(new ServerConfig(str_repeat('k', 32), maxBufferBytes: 65536, presenceMaxMembers: 1000))->presenceMaxMembers->toBe(1000);
});

it('requires the full maximal presence event to fit the payload limit', function () {
    $topic = 'presence-'.str_repeat('"', 191);
    $member = new Member('member', str_repeat('x', 100));
    $claim = $member->claim();
    $frame = Frame::event(new Event($topic, 'murmur.presence.joined', $claim));
    $limit = strlen(trim(explode('data: ', $frame, 2)[1]));
    $memberBytes = strlen(json_encode($claim, JSON_THROW_ON_ERROR));
    expect(fn () => new ServerConfig(str_repeat('k', 32), maxPayloadBytes: $limit - 1, presenceMaxMemberBytes: $memberBytes))
        ->toThrow(InvalidArgumentException::class, 'MURMUR_MAX_PAYLOAD_BYTES');
    expect(new ServerConfig(str_repeat('k', 32), maxPayloadBytes: $limit, presenceMaxMemberBytes: $memberBytes)->maxPayloadBytes)->toBe($limit);
});

it('reports the minimum buffer required by configured presence chunks', function () {
    expect(fn () => new ServerConfig(str_repeat('k', 32), maxBufferBytes: 1024))
        ->toThrow(InvalidArgumentException::class, '22528');
});
