<?php

namespace Arttecs\Murmur\Server\Presence;

use InvalidArgumentException;

/**
 * Derive Redis presence keys in the event stream's cluster slot.
 *
 * @internal
 */
class RedisPresenceKeys
{
    public static function namespace(string $stream): string
    {
        return self::prefix($stream).hash('sha256', $stream).':';
    }

    public static function prefix(string $stream): string
    {
        $opening = strpos($stream, '{');
        if ($opening !== false) {
            $closing = strpos($stream, '}', $opening + 1);
            if ($closing !== false && $closing > $opening + 1) {
                return substr($stream, $opening, $closing - $opening + 1).':presence:';
            }
        } elseif ($stream !== '' && ! str_contains($stream, '}')) {
            return '{'.$stream.'}:presence:';
        }

        throw new InvalidArgumentException("The murmur.redis.stream key [{$stream}] must contain a non-empty hash tag or no braces. Set MURMUR_PRESENCE=false to disable presence.");
    }
}
