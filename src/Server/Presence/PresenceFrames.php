<?php

namespace Arttecs\Murmur\Server\Presence;

use Generator;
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

    /** Yield complete frames and indicate whether each ends the snapshot. */
    public static function snapshot(string $topic, PresenceSnapshot $snapshot, int $limit): Generator
    {
        $prefix = 'event: murmur.presence.members'."\ndata: ".json_encode([
            'topic' => $topic,
            'position' => $snapshot->position === null ? null : (string) $snapshot->position,
        ], JSON_THROW_ON_ERROR);
        $prefix = substr($prefix, 0, -1).',"members":[';
        $part = 0;
        $members = '';

        foreach ($snapshot->members as $member) {
            $encoded = json_encode($member->claim(PHP_INT_MAX), JSON_THROW_ON_ERROR);
            if (strlen($prefix) + strlen($encoded) + 50 > $limit) {
                throw new RuntimeException('A stored presence member exceeds the snapshot chunk limit.');
            }
            if ($members !== '' && strlen($prefix) + strlen($members) + strlen($encoded) + 51 > $limit) {
                yield [$prefix.$members.'],"part":'.$part.',"more":true}'."\n\n", false];
                $part++;
                $members = '';
            }
            $members .= ($members === '' ? '' : ',').$encoded;
        }

        yield [$prefix.$members.'],"part":'.$part.'}'."\n\n", true];
    }
}
