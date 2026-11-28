<?php

namespace Arttecs\Murmur\Exceptions;

use RuntimeException;

/**
 * Indicate that an event could not be published to the Murmur server.
 */
class PublishFailed extends RuntimeException
{
    /** Whether the server reported that it did not accept the event. */
    public function isSafeToRetry(): bool
    {
        return $this->getCode() === 503;
    }

    /** Whether the event may have been accepted before the reply was lost. */
    public function hasUnknownOutcome(): bool
    {
        return $this->getCode() === 504;
    }
}
