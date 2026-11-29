<?php

namespace Arttecs\Murmur\Server;

/**
 * Validate connection identifiers and socket IDs used for sender exclusion.
 *
 * @internal
 */
class ConnectionId
{
    /**
     * Determine whether the value is a well-formed connection identifier.
     */
    public static function isValid(string $value): bool
    {
        return preg_match('/\A[0-9a-f]{32}\z/', $value) === 1;
    }

    /**
     * Parse a socket ID into its connection ID and optional tab suffix.
     *
     * @return array{string, ?string}|null
     */
    public static function parseSocketId(string $value): ?array
    {
        if (preg_match('/\A([0-9a-f]{32})(?:\.([0-9a-f]{16}))?\z/', $value, $matches) !== 1) {
            return null;
        }

        return [$matches[1], $matches[2] ?? null];
    }
}
