<?php

namespace Arttecs\Murmur\Server\Auth;

use SensitiveParameter;

/**
 * Sign and verify capabilities for changing live subscriptions.
 *
 * @internal
 */
class ControlCredential
{
    /**
     * Issue a credential scoped to one server and one stream.
     */
    public static function issue(#[SensitiveParameter] string $secret, string $node, string $handle): string
    {
        $key = hash_hmac('sha256', 'murmur-control-v1', $secret, true);
        $mac = hash_hmac('sha256', "$node.$handle", $key, true);

        return "v1.$node.$handle.".rtrim(strtr(base64_encode($mac), '+/', '-_'), '=');
    }

    /** Extract and verify a Bearer credential from a control request. */
    public static function fromAuthorization(#[SensitiveParameter] string $secret, #[SensitiveParameter] string $header): ?array
    {
        return preg_match('/\ABearer +(\S+)\z/i', $header, $match)
            ? static::verify($secret, $match[1]) : null;
    }

    /**
     * Verify the credential and extract its routing identifiers.
     *
     * @return array{node: string, handle: string}|null
     */
    public static function verify(#[SensitiveParameter] string $secret, #[SensitiveParameter] string $credential): ?array
    {
        if (! preg_match('/\Av1\.([0-9a-f]{16})\.([0-9a-f]{32})\.[A-Za-z0-9_-]{43}\z/', $credential, $parts)) {
            return null;
        }

        [, $node, $handle] = $parts;

        return hash_equals(static::issue($secret, $node, $handle), $credential) ? compact('node', 'handle') : null;
    }
}
