<?php

namespace Arttecs\Murmur\Server\Auth;

use InvalidArgumentException;
use JsonException;
use stdClass;

/**
 * The signed identity and optional information of a presence member.
 */
readonly class Member
{
    public const DEFAULT_MAX_BYTES = 2048;

    public const JSON_DEPTH = 32;

    public mixed $info;

    private string $json;

    /** Validate and freeze the member identity and information. */
    public function __construct(public string $id, mixed $info = null)
    {
        if (! self::isValidId($id)) {
            throw new InvalidArgumentException('A presence member ID must be 1 to 128 bytes without control characters.');
        }

        try {
            $claim = ['id' => $id];

            if ($info !== null) {
                $claim['info'] = $info;
            }

            $this->json = json_encode($claim, JSON_THROW_ON_ERROR);
            $this->info = json_decode($this->json, false, self::JSON_DEPTH, JSON_THROW_ON_ERROR)->info ?? null;
        } catch (JsonException $exception) {
            throw new InvalidArgumentException('Presence member information must be valid JSON.', 0, $exception);
        }
    }

    /** Check the signed member ID format. */
    public static function isValidId(string $id): bool
    {
        return strlen($id) <= 128 && preg_match('/\A[^\p{Cc}]+\z/u', $id) === 1;
    }

    /** Validate a decoded member claim. */
    public static function fromClaim(mixed $claim, int $maxBytes): self
    {
        if (! $claim instanceof stdClass || ! is_string($claim->id ?? null) || array_diff(array_keys(get_object_vars($claim)), ['id', 'info']) !== []) {
            throw new InvalidArgumentException('A presence member claim must contain a string ID and optional information.');
        }

        try {
            if (strlen(json_encode($claim, JSON_THROW_ON_ERROR)) > $maxBytes) {
                throw new InvalidArgumentException('The presence member exceeds the configured byte limit.');
            }
        } catch (JsonException $exception) {
            throw new InvalidArgumentException('Presence member information must be valid JSON.', 0, $exception);
        }

        $member = new self($claim->id, $claim->info ?? null);
        $member->claim($maxBytes);

        return $member;
    }

    /** Decode a size- and depth-limited member claim from relay JSON. */
    public static function fromJson(mixed $json, int $maxBytes): self
    {
        if (! is_string($json) || strlen($json) > $maxBytes) {
            throw new InvalidArgumentException('The relayed presence member must be size-limited JSON.');
        }

        try {
            return self::fromClaim(json_decode($json, false, self::JSON_DEPTH, JSON_THROW_ON_ERROR), $maxBytes);
        } catch (JsonException $error) {
            throw new InvalidArgumentException('The relayed presence member is invalid.', 0, $error);
        }
    }

    /** Return a copy of the member claim within the configured byte limit. */
    public function claim(int $maxBytes = self::DEFAULT_MAX_BYTES): stdClass
    {
        if (strlen($this->json) > $maxBytes) {
            throw new InvalidArgumentException('The presence member exceeds the configured byte limit.');
        }

        return json_decode($this->json, false, self::JSON_DEPTH, JSON_THROW_ON_ERROR);
    }
}
