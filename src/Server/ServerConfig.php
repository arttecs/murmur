<?php

namespace Arttecs\Murmur\Server;

use Arttecs\Murmur\Server\Auth\Secret;
use Arttecs\Murmur\Server\Http\Origin;
use Arttecs\Murmur\Server\Presence\PresenceFrames;
use InvalidArgumentException;
use SensitiveParameter;

/**
 * Hold the settings for the Murmur HTTP server.
 */
readonly class ServerConfig
{
    /**
     * The normalized origins allowed to open a subscription.
     *
     * @var list<string>
     */
    public array $allowedOrigins;

    /**
     * The normalized origin of the server's public URL.
     */
    public ?string $publicOrigin;

    /**
     * Create the server configuration and validate its settings.
     *
     * @param  list<string>  $allowedOrigins
     * @param  int  $maxSubscriptionBytes  Maximum bytes accepted in a subscription request body.
     * @param  bool  $liveSubscriptions  Whether open streams can change their subscriptions.
     * @param  int  $subscriptionChangesPerMinute  Maximum burst and refill per minute for a connection.
     * @param  float  $relayTimeoutSeconds  Maximum time to wait for a relay reply, in seconds.
     * @param  int  $relaySendsPerMinute  Node-wide burst and refill per minute for relay sends.
     * @param  bool  $reusePort  Allow supervised server workers to bind the same address.
     *
     * @throws InvalidArgumentException
     */
    public function __construct(
        #[SensitiveParameter] public string $secret,
        public string $host = '127.0.0.1',
        public int $port = 8080,
        public float $heartbeatSeconds = 20.0,
        public int $retryMs = 3000,
        public int $maxConnections = 900,
        public int $maxTopicsPerConnection = 50,
        public int $maxPayloadBytes = 65536,
        public int $maxBufferBytes = 1048576,
        array $allowedOrigins = [],
        public bool $publishEnabled = true,
        public int $signatureToleranceSeconds = 60,
        public int $maxSockets = 1000,
        public float $requestTimeoutSeconds = 10.0,
        public int $maxReplayEvents = 1000,
        public float $shutdownGraceSeconds = 5.0,
        public int $loopLagThresholdMs = 100,
        public float $shutdownSpreadSeconds = 2.0,
        public int $backlog = 4096,
        public int $maxTopicsPerPublish = 100,
        ?string $publicOrigin = null,
        public int $maxSubscriptionBytes = 32768,
        public bool $liveSubscriptions = true,
        public int $subscriptionChangesPerMinute = 120,
        public float $relayTimeoutSeconds = 2.0,
        public int $relaySendsPerMinute = 6000,
        public bool $reusePort = false,
        public bool $presence = true,
        public int $presenceMaxMembers = 100,
        public int $presenceMaxMemberBytes = 2048,
        public float $presenceLeaveGraceSeconds = 5.0,
        public bool $clientEvents = false,
        public int $maxWhisperBytes = 4096,
        public int $whispersPerMinute = 300,
        public int $whisperSendsPerMinute = 6000,
        public string $relayPrefix = 'murmur:relay',
    ) {
        Secret::assertValid($secret);

        if ($clientEvents && ! $liveSubscriptions) {
            throw new InvalidArgumentException('MURMUR_CLIENT_EVENTS requires MURMUR_LIVE_SUBSCRIPTIONS.');
        }

        if ($maxWhisperBytes < 64 || ($clientEvents && $maxWhisperBytes > $maxPayloadBytes)) {
            throw new InvalidArgumentException('MURMUR_MAX_WHISPER_BYTES must be at least 64 and, when client events are enabled, no greater than MURMUR_MAX_PAYLOAD_BYTES.');
        }

        if ($whispersPerMinute < 1 || $whispersPerMinute > 1000000 || $whisperSendsPerMinute < 1 || $whisperSendsPerMinute > 1000000) {
            throw new InvalidArgumentException('MURMUR_WHISPERS_PER_MINUTE and MURMUR_WHISPER_SENDS_PER_MINUTE must be from 1 to 1000000.');
        }

        $origins = [];

        foreach ($allowedOrigins as $origin) {
            $normalized = $origin === '*' ? '*' : (is_string($origin) ? Origin::normalize($origin) : null);

            if ($normalized === null) {
                throw new InvalidArgumentException('The allowedOrigins setting must contain only * or valid origins without a path, query, or fragment.');
            }

            $origins[] = $normalized;
        }

        $this->allowedOrigins = $origins;
        $this->publicOrigin = $publicOrigin === null ? null : Origin::normalize($publicOrigin);

        if ($publicOrigin !== null && $this->publicOrigin === null) {
            throw new InvalidArgumentException('The publicOrigin setting must be a valid origin without a path, query, or fragment.');
        }

        if ($port < 1 || $port > 65535) {
            throw new InvalidArgumentException('The port must be between 1 and 65535.');
        }

        foreach (compact(
            'heartbeatSeconds',
            'backlog',
            'retryMs',
            'maxConnections',
            'maxSockets',
            'maxTopicsPerConnection',
            'maxTopicsPerPublish',
            'maxPayloadBytes',
            'maxSubscriptionBytes',
            'subscriptionChangesPerMinute',
            'relayTimeoutSeconds',
            'relaySendsPerMinute',
            'maxBufferBytes',
            'maxReplayEvents',
            'requestTimeoutSeconds',
            'signatureToleranceSeconds',
            'shutdownGraceSeconds',
            'loopLagThresholdMs',
        ) as $setting => $value) {
            if ($value <= 0 || ! is_finite((float) $value)) {
                throw new InvalidArgumentException("The {$setting} setting must be positive and finite.");
            }
        }

        if (! is_finite($shutdownSpreadSeconds) || $shutdownSpreadSeconds < 0 || $shutdownSpreadSeconds >= $shutdownGraceSeconds) {
            throw new InvalidArgumentException('The shutdownSpreadSeconds setting must be non-negative and less than shutdownGraceSeconds.');
        }

        if ($presenceMaxMembers < 1 || $presenceMaxMemberBytes < 64) {
            throw new InvalidArgumentException('The presenceMaxMembers and presenceMaxMemberBytes settings must be at least 1 and 64 respectively.');
        }

        if ($presence && $presenceMaxMemberBytes > PresenceFrames::chunkBytes($maxBufferBytes) - PresenceFrames::OVERHEAD) {
            $minimum = ($presenceMaxMemberBytes + PresenceFrames::OVERHEAD) * 8;
            throw new InvalidArgumentException("MURMUR_MAX_BUFFER_BYTES must be at least {$minimum} for MURMUR_PRESENCE_MAX_MEMBER_BYTES (presenceMaxMemberBytes) plus framing, and one member plus framing must fit the 65536-byte chunk cap. Set MURMUR_PRESENCE=false to disable presence.");
        }

        if (! is_finite($presenceLeaveGraceSeconds) || $presenceLeaveGraceSeconds < 0 || $presenceLeaveGraceSeconds > 3600) {
            throw new InvalidArgumentException('The presenceLeaveGraceSeconds setting must be between 0 and 3600 seconds.');
        }

        if ($backlog > 65535) {
            throw new InvalidArgumentException('The backlog setting must not exceed 65535.');
        }

        if ($maxSockets < $maxConnections) {
            throw new InvalidArgumentException('The maxSockets setting must be at least maxConnections.');
        }
    }
}
