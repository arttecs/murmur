<?php

namespace Arttecs\Murmur\Server\Sse;

use Arttecs\Murmur\Server\Event;
use Arttecs\Murmur\Server\EventId;
use Arttecs\Murmur\Server\Server;

/**
 * Encode server-sent event frames.
 *
 * @internal
 */
class Frame
{
    /**
     * Encode an event as a server-sent event frame.
     *
     * @throws \JsonException
     */
    public static function event(Event $event, ?string $exceptTab = null): string
    {
        $data = json_encode(
            ['topic' => $event->topic, 'data' => $event->data] + ($exceptTab === null ? [] : ['except_tab' => $exceptTab]),
            JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR,
        );

        $id = $event->id === null ? '' : "id: {$event->id}\n";

        return "{$id}event: {$event->name}\ndata: {$data}\n\n";
    }

    /**
     * Encode a comment frame, used as a heartbeat.
     */
    public static function comment(string $text = 'ping'): string
    {
        $text = str_replace(["\r", "\n"], ' ', $text);

        return ": {$text}\n\n";
    }

    /**
     * Encode a heartbeat with an optional replay position.
     */
    public static function heartbeat(?EventId $position = null): string
    {
        $id = $position === null ? '' : "id: {$position}\n";

        return "{$id}event: murmur.heartbeat\ndata: {}\n\n";
    }

    /**
     * Encode the reconnection delay frame.
     */
    public static function retry(int $ms): string
    {
        return "retry: {$ms}\n\n";
    }

    /**
     * Announce the connection ID, capabilities, and optional control credential without setting a replay cursor.
     */
    public static function connected(string $id, float $heartbeat, ?string $control = null, bool $presence = false, bool $whisper = false): string
    {
        $data = ['connection_id' => $id, 'protocol' => Server::PROTOCOL, 'capabilities' => ['post', 'tab-exclusion'], 'heartbeat' => $heartbeat];

        if ($control !== null) {
            $data['control'] = $control;
        }

        if ($presence) {
            $data['capabilities'][] = 'presence';
        }

        if ($whisper) {
            $data['capabilities'][] = 'whisper';
        }

        return "event: murmur.connected\ndata: ".json_encode($data, JSON_THROW_ON_ERROR)."\n\n";
    }

    /**
     * Acknowledge attachment and advance the cursor to the sampled log tail.
     */
    public static function attached(?EventId $tail): string
    {
        $id = $tail === null ? '' : "id: {$tail}\n";

        return "{$id}event: murmur.attached\ndata: {}\n\n";
    }

    /**
     * Encode the frame that signals missed events that can no longer be replayed.
     */
    public static function gap(): string
    {
        return "event: murmur.gap\ndata: {}\n\n";
    }
}
