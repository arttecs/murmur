<?php

namespace Arttecs\Murmur\Server\Process;

use Arttecs\Murmur\Server\ConnectionId;
use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\Topic;
use InvalidArgumentException;
use JsonException;

/**
 * Size worker frames and validate publish metadata and assigned batches.
 *
 * @internal
 */
class WorkerProtocol
{
    /**
     * Bound the publish payload, batch metadata and subscription relay envelopes.
     *
     * Compact reserialization may expand short exponent notation into decimal.
     * The fixed allowance covers outer headers and envelope fields. A batch needs
     * up to five times the incoming body for reserialized data, plus each topic
     * at two bytes per input byte, its assigned ID and JSON delimiters.
     * A relay has a requested topic list and up to three grants per connection
     * topic slot, one active and two spare. Each grant has one escaped topic,
     * JSON field names and delimiters, a numeric expiration, and one signed
     * presence member at two bytes per input byte with its field name. Replies
     * have at most two topic lists.
     */
    public static function frameLimit(int $payloadBytes, int $publishTopics, int $connectionTopics, int $memberBytes, int $maxMembers, int $whisperBytes): int
    {
        $cap = intdiv(PHP_INT_MAX, 4);
        $batchTopic = 2 * Topic::MAX_BYTES + 48;
        $member = 2 * min(max(0, $memberBytes), intdiv($cap, 16)) + 16;
        $relayTopic = (2 * Topic::MAX_BYTES + 3) + 3 * (2 * Topic::MAX_BYTES + 56 + $member);
        $batch = 5 * min($payloadBytes, intdiv($cap, 5)) + $batchTopic * min($publishTopics, intdiv($cap, $batchTopic));
        $relay = $relayTopic * min($connectionTopics, intdiv($cap, $relayTopic));

        $snapshot = $member * min($maxMembers, intdiv($cap, $member));
        $whisper = 8 * min($whisperBytes, intdiv($cap, 16)) + $member + 1024;

        return 4096 + max($batch, $relay, $snapshot, $whisper, $member);
    }

    /** Decode an assigned ID from an untrusted frame. */
    public static function id(mixed $value): ?EventId
    {
        return is_string($value) ? EventId::tryParse($value) : null;
    }

    /** Validate shared metadata without inspecting the opaque event payload. */
    public static function validBatch(array $message, int $maxTopics, bool $assigned = false): bool
    {
        $topics = $message['topics'] ?? null;
        $name = $message['name'] ?? null;
        $except = $message['except'] ?? null;

        if (! is_array($topics) || ! array_is_list($topics) || $topics === [] || count($topics) > $maxTopics
            || ! is_string($name) || (! Event::isPublishableName($name) && ! ($assigned && in_array($name, ['murmur.presence.joined', 'murmur.presence.left'], true))) || ! is_string($message['data'] ?? null)
            || ($except !== null && (! is_string($except) || ConnectionId::parseSocketId($except) === null))) {
            return false;
        }

        $seen = [];
        foreach ($topics as $topic) {
            if (! is_string($topic) || ! Topic::isValid($topic) || isset($seen[$topic])) {
                return false;
            }
            $seen[$topic] = true;
        }

        return true;
    }

    /** Decode one shared data value and expand the assigned batch on the replica. */
    public static function events(array $message): ?array
    {
        $topics = $message['topics'] ?? null;
        $ids = $message['ids'] ?? null;
        if (! is_array($topics) || ! is_array($ids) || ! array_is_list($ids) || count($ids) !== count($topics)
            || ! self::validBatch($message, count($topics), assigned: true)) {
            return null;
        }

        try {
            $data = json_decode($message['data'], false, 512, JSON_THROW_ON_ERROR);
            $events = [];
            foreach ($topics as $index => $topic) {
                $id = self::id($ids[$index]);
                if ($id === null) {
                    return null;
                }
                $events[] = new Event($topic, $message['name'], $data, $id, $message['except'] ?? null);
            }

            return $events;
        } catch (InvalidArgumentException|JsonException) {
            return null;
        }
    }

    /** Check the address format required by the relay. */
    public static function node(mixed $node): bool
    {
        return is_string($node) && preg_match('/\A[0-9a-f]{16}\z/', $node) === 1;
    }

    /** Check opaque request and worker identifiers. */
    public static function token(mixed $token): bool
    {
        return is_string($token) && preg_match('/\A[0-9a-f]{32}\z/', $token) === 1;
    }
}
