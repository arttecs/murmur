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
     * @param  list<string>  $added  Topics added to the stream.
     * @param  list<string>  $removed  Topics removed from the stream.
     * @param  string  $connectionId  Identifier of the stream.
     * @param  string  $node  Name of the serving node.
     * @param  int  $occurredAt  Unix time of the change.
     */
    public function __construct(
        public string $connectionId,
        public string $node,
        public array $added,
        public array $removed,
        public int $occurredAt,
    ) {}
}
