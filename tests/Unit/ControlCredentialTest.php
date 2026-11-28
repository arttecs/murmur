<?php

use Arttecs\Murmur\Server\Auth\ControlCredential;

it('verifies only intact control credentials issued with the same secret', function () {
    $secret = str_repeat('s', 32);
    $node = str_repeat('a', 16);
    $handle = str_repeat('b', 32);
    $credential = ControlCredential::issue($secret, $node, $handle);

    expect(ControlCredential::verify($secret, $credential))->toBe(compact('node', 'handle'))
        ->and(ControlCredential::verify(str_repeat('t', 32), $credential))->toBeNull();

    expect(ControlCredential::verify($secret, $credential.'.extra'))->toBeNull()
        ->and(ControlCredential::verify($secret, substr($credential, 0, -1)))->toBeNull()
        ->and(ControlCredential::verify($secret, ControlCredential::issue($secret, str_repeat('z', 16), $handle)))->toBeNull();

    $rawMac = rtrim(strtr(base64_encode(hash_hmac('sha256', "$node.$handle", $secret, true)), '+/', '-_'), '=');
    expect(ControlCredential::verify($secret, "v1.$node.$handle.$rawMac"))->toBeNull();

    foreach (explode('.', $credential) as $index => $segment) {
        $parts = explode('.', $credential);
        $parts[$index] = ($segment[0] === 'a' ? 'b' : 'a').substr($segment, 1);
        expect(ControlCredential::verify($secret, implode('.', $parts)))->toBeNull();
    }
});
