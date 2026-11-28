<?php

namespace Arttecs\Murmur\Server\Process;

use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\Topic;
use InvalidArgumentException;
use JsonException;

/**
 * Encode event data without changing JSON objects into arrays.
 *
 * @internal
 */
class WorkerProtocol
{
    /** Allow for JSON re-escaping and metadata, including subscription relay envelopes. */
    public static function frameLimit(int $payloadBytes, int $subscriptionBytes): int
    {
        return 65_536 + 12 * min(max($payloadBytes, $subscriptionBytes), intdiv(intdiv(PHP_INT_MAX, 2) - 65_536, 12));
    }

    /** Serialize an assigned event. */
    public static function eventFrame(Event $event): string
    {
        return Channel::encode([
            'type' => 'event',
            'topic' => $event->topic,
            'name' => $event->name,
            'data' => json_encode($event->data, JSON_THROW_ON_ERROR),
            'except' => $event->except,
            'id' => (string) $event->id,
        ]);
    }

    /** Decode an assigned ID from an untrusted frame. */
    public static function id(mixed $value): ?EventId
    {
        return is_string($value) ? EventId::tryParse($value) : null;
    }

    /** Validate and expand one compact publish batch or one assigned event. */
    public static function events(array $message, bool $assigned, int $maxTopics = 1): ?array
    {
        $topics = $assigned ? [$message['topic'] ?? null] : ($message['topics'] ?? null);
        $name = $message['name'] ?? null;
        $data = $message['data'] ?? null;
        $except = $message['except'] ?? null;
        $id = self::id($message['id'] ?? null);

        if (! is_array($topics) || ! array_is_list($topics) || $topics === [] || count($topics) > $maxTopics
            || ! is_string($name) || ! ($assigned ? Event::isValidName($name) : Event::isPublishableName($name)) || ! is_string($data)
            || ($except !== null && ! is_string($except)) || ($assigned && $id === null)) {
            return null;
        }

        try {
            $data = json_decode($data, false, 512, JSON_THROW_ON_ERROR);
            json_encode($data, JSON_THROW_ON_ERROR);
            $events = [];
            foreach ($topics as $topic) {
                if (! is_string($topic) || ! Topic::isValid($topic) || isset($events[$topic])) {
                    return null;
                }

                $events[$topic] = new Event($topic, $name, $data, $id, $except);
            }

            return array_values($events);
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
