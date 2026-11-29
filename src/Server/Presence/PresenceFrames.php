<?php

namespace Arttecs\Murmur\Server\Presence;

use InvalidArgumentException;
use RuntimeException;

/** @internal */
class PresenceFrames
{
    /** The client retains this many presence transitions per topic. */
    public const CLIENT_TAIL = 1024;

    /** Limit transitions during a snapshot to half the client's tail. */
    public const SNAPSHOT_TAIL = self::CLIENT_TAIL / 2;

    /** Bound the 200-byte topic after JSON escaping (at most 600 bytes), plus the SSE and JSON metadata. */
    public const OVERHEAD = 768;

    /** Calculate the maximum bytes in one presence frame. */
    public static function chunkBytes(int $buffer): int
    {
        return min(65536, intdiv($buffer, 8));
    }

    /** Bound the joined event JSON using the 200-byte presence topic with maximal escaping. */
    public static function joinedPayloadBytes(int $memberBytes): int
    {
        return $memberBytes + strlen('{"topic":"","data":}') + strlen('presence-') + 2 * (200 - strlen('presence-'));
    }

    /** Ensure the Redis reader can decode the largest presence event. */
    public static function validateRedisPayload(int $maxPayloadBytes, int $maxMemberBytes): void
    {
        $minimum = self::joinedPayloadBytes($maxMemberBytes);
        if ($maxPayloadBytes < $minimum) {
            throw new InvalidArgumentException("MURMUR_MAX_PAYLOAD_BYTES must be at least {$minimum} to fit MURMUR_PRESENCE_MAX_MEMBER_BYTES and the presence event envelope. Set MURMUR_PRESENCE=false to disable presence.");
        }
    }

    /** Encode complete frames once for connections sharing the snapshot. */
    public static function snapshot(string $topic, PresenceSnapshot $snapshot, int $limit): PresenceChunks
    {
        $prefix = 'event: murmur.presence.members'."\ndata: ".json_encode([
            'topic' => $topic,
            'position' => $snapshot->position === null ? null : (string) $snapshot->position,
        ], JSON_THROW_ON_ERROR);
        $prefix = substr($prefix, 0, -1).',"members":[';
        $frames = [];
        $part = 0;
        $members = '';

        foreach ($snapshot->members as $member) {
            $encoded = json_encode($member->claim(PHP_INT_MAX), JSON_THROW_ON_ERROR);
            if (strlen($prefix) + strlen($encoded) + 50 > $limit) {
                throw new RuntimeException('A stored presence member exceeds the snapshot chunk limit.');
            }
            if ($members !== '' && strlen($prefix) + strlen($members) + strlen($encoded) + 51 > $limit) {
                $frames[] = $prefix.$members.'],"part":'.$part.',"more":true}'."\n\n";
                $part++;
                $members = '';
            }
            $members .= ($members === '' ? '' : ',').$encoded;
        }

        $frames[] = $prefix.$members.'],"part":'.$part.'}'."\n\n";

        return new PresenceChunks($frames);
    }
}
