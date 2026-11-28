<?php

namespace Arttecs\Murmur\Server;

/**
 * Validate and classify topic names.
 *
 * @internal
 */
class Topic
{
    /** Maximum length of a topic in bytes. */
    public const MAX_BYTES = 200;

    /**
     * Determine if the given topic name is valid.
     */
    public static function isValid(string $name): bool
    {
        return preg_match('/\A[^\x00-\x20\x7F,]{1,'.self::MAX_BYTES.'}\z/', $name) === 1 && preg_match('//u', $name) === 1;
    }

    /**
     * Determine if the given topic is private.
     */
    public static function isPrivate(string $name): bool
    {
        return str_starts_with($name, 'private-');
    }

    /** Determine whether a topic carries member presence. */
    public static function isPresence(string $name): bool
    {
        return str_starts_with($name, 'presence-');
    }

    /** Determine whether a topic requires a subscription token. */
    public static function requiresToken(string $name): bool
    {
        return static::isPrivate($name) || static::isPresence($name);
    }
}
