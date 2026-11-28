<?php

namespace Arttecs\Murmur\Events;

/**
 * The topic set of an attached SSE connection changed.
 */
readonly class SubscriptionsChanged
{
    /**
     * Create an event with the exact topic changes.
     *
     * @param  list<string>  $added
     * @param  list<string>  $removed
     */
    public function __construct(
        /** Identifier of the stream. */
        public string $connectionId,
        /** Name of the serving node. */
        public string $node,
        /** Topics added to the stream. */
        public array $added,
        /** Topics removed from the stream. */
        public array $removed,
        /** Unix time of the change. */
        public int $occurredAt,
    ) {}
}
