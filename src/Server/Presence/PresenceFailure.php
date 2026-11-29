<?php

namespace Arttecs\Murmur\Server\Presence;

/** @internal */
enum PresenceFailure: string
{
    case Full = 'full';
    case Retry = 'retry';
}
