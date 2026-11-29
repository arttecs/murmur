<?php

namespace Arttecs\Murmur\Exceptions;

use RuntimeException;
use Throwable;

/**
 * Indicate that an event could not be published to the Murmur server.
 */
class PublishFailed extends RuntimeException
{
    /**
     * Describe the failed request and any earlier accepted topics in the same call.
     *
     * @param  list<string>  $acceptedTopics
     */
    public function __construct(
        string $message = '',
        int $code = 0,
        ?Throwable $previous = null,
        /** Explicit retry classification for the failed request. */
        protected ?bool $safeToRetry = null,
        /** Explicit outcome classification for the failed request. */
        protected ?bool $unknownOutcome = null,
        /** Topics accepted before this failure. */
        protected array $acceptedTopics = [],
    ) {
        parent::__construct($message, $code, $previous);
    }

    /** Whether retrying the entire publish call is safe. */
    public function isSafeToRetry(): bool
    {
        return $this->acceptedTopics === [] && ($this->safeToRetry ?? $this->getCode() === 503);
    }

    /** Whether the failed request may have been accepted before the reply was lost. */
    public function hasUnknownOutcome(): bool
    {
        return $this->unknownOutcome ?? $this->getCode() === 504;
    }

    /**
     * Get topics confirmed accepted before a later request failed.
     *
     * @return list<string>
     */
    public function acceptedTopics(): array
    {
        return $this->acceptedTopics;
    }
}
