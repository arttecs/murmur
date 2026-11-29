<?php

$setting = function (string $name, mixed $default = null): mixed {
    $value = env($name);

    return $value === null || (is_string($value) && trim($value) === '') ? $default : $value;
};

$durationSetting = function (string $name, int|float $default) use ($setting): mixed {
    $value = $setting($name, $default);

    return is_numeric($value) ? $value + 0 : $value;
};

return [
    /**
     * Transport used by Laravel and the server. Use http for one server,
     * redis to share history across servers, or a registered custom driver.
     */
    'driver' => (string) env('MURMUR_DRIVER', 'http'),

    /**
     * Shared signing secret for subscription tokens and HTTP publish requests.
     * Set the same secret of at least 32 bytes in Laravel and on every server.
     */
    'secret' => ($secret = env('MURMUR_SECRET')) === null ? null : (string) $secret,

    /**
     * Listener address, SSE timing, and connection limits. Keep the loopback
     * bind for a local proxy, and tune capacity and byte limits for your traffic.
     */
    'server' => [
        /** Address to bind. Change this to accept traffic from another host. */
        'host' => (string) env('MURMUR_HOST', '127.0.0.1'),
        /** TCP port to listen on. Change this if the default port is in use. */
        'port' => (int) env('MURMUR_PORT', 8080),
        /** Server processes sharing a port. Connection, socket, and other server limits apply per process. */
        'workers' => env('MURMUR_WORKERS', 1),
        /**
         * Listen backlog, capped by net.core.somaxconn (Linux) or kern.ipc.somaxconn (macOS).
         */
        'backlog' => (int) env('MURMUR_BACKLOG', 4096),

        /** Seconds between manual cycle collections, at least 1. Set to 0 to keep PHP's automatic collector. */
        'gc_interval' => is_numeric($gcInterval = env('MURMUR_GC_INTERVAL', 300.0)) ? (float) $gcInterval : $gcInterval,

        /** Seconds between SSE heartbeats. Keep this below the proxy idle timeout. */
        'heartbeat' => (float) env('MURMUR_HEARTBEAT', 20),
        /** Milliseconds clients should wait before reconnecting. Increase this to ease reconnect spikes. */
        'retry_ms' => (int) env('MURMUR_RETRY_MS', 3000),
        /** Retained event count across all topics. Increase this to keep more replay history. */
        'log_size' => (int) env('MURMUR_LOG_SIZE', 10000),
        /** Maximum open SSE connections. Size this for your event loop and host capacity. */
        'max_connections' => (int) env('MURMUR_MAX_CONNECTIONS', 900),
        /** Maximum open TCP sockets, including SSE. Keep room above the SSE limit for HTTP requests. */
        'max_sockets' => (int) env('MURMUR_MAX_SOCKETS', 1000),
        /** Seconds allowed to complete an HTTP request. Increase this for slower uploads. */
        'request_timeout' => (float) env('MURMUR_REQUEST_TIMEOUT', 10.0),
        /** Maximum events per replay. Increase this if clients must recover longer interruptions. */
        'max_replay_events' => (int) env('MURMUR_MAX_REPLAY_EVENTS', 1000),
        /** Maximum topics in one subscription. Adjust this for clients that combine topics. */
        'max_topics_per_connection' => (int) env('MURMUR_MAX_TOPICS_PER_CONNECTION', 50),
        /** Maximum publish payload size in bytes. Increase this if events need more space. */
        'max_payload_bytes' => (int) env('MURMUR_MAX_PAYLOAD_BYTES', 65536),
        /** Maximum number of topics in one signed publish request. Laravel splits longer lists into several requests. */
        'max_topics_per_publish' => (int) env('MURMUR_MAX_TOPICS_PER_PUBLISH', 100),
        /** Maximum subscription request body size in bytes. Increase this for larger subscriptions. */
        'max_subscription_bytes' => (int) env('MURMUR_MAX_SUBSCRIPTION_BYTES', 32768),
        /** Allow clients to update subscriptions on an open stream. */
        'live_subscriptions' => filter_var($setting('MURMUR_LIVE_SUBSCRIPTIONS', true), FILTER_VALIDATE_BOOL, FILTER_NULL_ON_FAILURE)
            ?? throw new InvalidArgumentException('The MURMUR_LIVE_SUBSCRIPTIONS setting must be a boolean.'),
        'client_events' => filter_var($setting('MURMUR_CLIENT_EVENTS', false), FILTER_VALIDATE_BOOL, FILTER_NULL_ON_FAILURE)
            ?? throw new InvalidArgumentException('The MURMUR_CLIENT_EVENTS setting must be a boolean.'),
        'max_whisper_bytes' => filter_var($setting('MURMUR_MAX_WHISPER_BYTES', 4096), FILTER_VALIDATE_INT, FILTER_NULL_ON_FAILURE)
            ?? throw new InvalidArgumentException('The MURMUR_MAX_WHISPER_BYTES setting must be an integer.'),
        'whispers_per_minute' => filter_var($setting('MURMUR_WHISPERS_PER_MINUTE', 300), FILTER_VALIDATE_INT, FILTER_NULL_ON_FAILURE)
            ?? throw new InvalidArgumentException('The MURMUR_WHISPERS_PER_MINUTE setting must be an integer.'),
        'whisper_sends_per_minute' => filter_var($setting('MURMUR_WHISPER_SENDS_PER_MINUTE', 6000), FILTER_VALIDATE_INT, FILTER_NULL_ON_FAILURE)
            ?? throw new InvalidArgumentException('The MURMUR_WHISPER_SENDS_PER_MINUTE setting must be an integer.'),
        /** Enable presence channels. A member's info is fixed when the member joins a channel and updates only after the member has fully left. */
        'presence' => filter_var($setting('MURMUR_PRESENCE', true), FILTER_VALIDATE_BOOL, FILTER_NULL_ON_FAILURE)
            ?? throw new InvalidArgumentException('The MURMUR_PRESENCE setting must be a boolean.'),
        /** Maximum distinct members in one presence channel. */
        'presence_max_members' => filter_var($setting('MURMUR_PRESENCE_MAX_MEMBERS', 100), FILTER_VALIDATE_INT, FILTER_NULL_ON_FAILURE)
            ?? throw new InvalidArgumentException('The MURMUR_PRESENCE_MAX_MEMBERS setting must be an integer.'),
        /** Maximum encoded bytes in a signed presence member. */
        'presence_max_member_bytes' => filter_var($setting('MURMUR_PRESENCE_MAX_MEMBER_BYTES', 2048), FILTER_VALIDATE_INT, FILTER_NULL_ON_FAILURE)
            ?? throw new InvalidArgumentException('The MURMUR_PRESENCE_MAX_MEMBER_BYTES setting must be an integer.'),
        /** Seconds to retain an entry after the connection leaves. */
        'presence_leave_grace' => is_numeric($presenceGrace = $durationSetting('MURMUR_PRESENCE_LEAVE_GRACE', 5.0))
            ? (float) $presenceGrace : throw new InvalidArgumentException('The MURMUR_PRESENCE_LEAVE_GRACE setting must be numeric.'),
        /** Changes allowed per connection per minute. */
        'subscription_changes_per_minute' => (int) env('MURMUR_SUBSCRIPTION_CHANGES_PER_MINUTE', 120),
        /** Maximum wait for a relay reply in seconds. */
        'relay_timeout' => (float) env('MURMUR_RELAY_TIMEOUT', 2.0),

        /** Maximum burst and refill per minute for outbound subscription relay requests. */
        'relay_sends_per_minute' => (int) env('MURMUR_RELAY_SENDS_PER_MINUTE', 6000),
        /** Maximum buffered bytes per SSE connection. Lower this to shed slow subscribers earlier. */
        'max_buffer_bytes' => (int) env('MURMUR_MAX_BUFFER_BYTES', 1048576),
        /**
         * Comma-separated browser origins allowed for SSE. Ports and bracketed IPv6
         * literals are canonicalized. Write internationalised hosts in punycode.
         * Leave empty to deny requests with an Origin header.
         */
        'allowed_origins' => array_values(array_filter(array_map(trim(...), explode(',', (string) env('MURMUR_ALLOWED_ORIGINS', ''))), fn (string $origin): bool => $origin !== '')),
        /** Allowed difference in seconds between the server clock and an HTTP publish timestamp. */
        'signature_tolerance' => (int) env('MURMUR_SIGNATURE_TOLERANCE', 60),
        /** Event loop delay in milliseconds above which the server warns. */
        'loop_lag_threshold_ms' => (int) env('MURMUR_LOOP_LAG_THRESHOLD_MS', 100),
        /** Seconds to drain connections and flush lifecycle batches from the start of shutdown. */
        'shutdown_grace' => (float) env('MURMUR_SHUTDOWN_GRACE', 5.0),
        /** Seconds over which to end open streams. Set to 0 to end them together. */
        'shutdown_spread' => (float) env('MURMUR_SHUTDOWN_SPREAD', 2.0),
        /**
         * Laravel channel for server errors and startup or shutdown messages. The
         * server writes from inside the event loop. Choose a fast local
         * channel such as stderr, a file, or syslog that makes no network requests.
         * Listeners of Laravel's MessageLogged event run inside the loop too.
         */
        'log_channel' => ((string) env('MURMUR_LOG_CHANNEL', '')) ?: null,
    ],

    /**
     * Base URL for browser subscriptions. Set it to the public proxy or load
     * balancer URL when browsers reach the server through an intermediary.
     */
    'public_url' => (string) env('MURMUR_PUBLIC_URL', 'http://127.0.0.1:8080'),

    /**
     * Base URL Laravel uses for HTTP publishing. Set it to
     * the address reachable from the Laravel application.
     */
    'publish_url' => (string) env('MURMUR_PUBLISH_URL', 'http://127.0.0.1:8080'),

    /**
     * Subscription token lifetime in seconds. Adjust how long a client can
     * subscribe before it needs a fresh token.
     */
    'token_ttl' => (int) env('MURMUR_TOKEN_TTL', 900),

    /**
     * Milliseconds to subtract from a new stream cursor. Increase this if
     * clocks on the application and event hosts can differ.
     */
    'stream_cursor_margin_ms' => (int) env('MURMUR_STREAM_CURSOR_MARGIN_MS', 1000),

    /**
     * Laravel's HTTP deadlines in seconds. Adjust them for a remote server
     * or to make requests fail faster when the server is unreachable.
     */
    'http' => [
        /** Total request deadline in seconds. */
        'timeout' => (float) env('MURMUR_HTTP_TIMEOUT', 2.0),
        /** Connection deadline in seconds. */
        'connect_timeout' => (float) env('MURMUR_HTTP_CONNECT_TIMEOUT', 1.0),
    ],

    /**
     * Redis transport settings. Point Laravel and the server at the same
     * database and stream when using the redis driver.
     */
    'redis' => [
        /** Name of the Laravel Redis connection used to append events. */
        'connection' => (string) env('MURMUR_REDIS_CONNECTION', 'default'),
        /** Redis URL used by the server for live reading and replay. */
        'url' => (string) env('MURMUR_REDIS_URL', 'redis://127.0.0.1:6379'),
        /** Pub/Sub channel prefix for relaying subscription changes. */
        'relay_prefix' => (string) $setting('MURMUR_REDIS_RELAY_PREFIX', 'murmur:relay'),
        /** Stream name before Laravel's Redis key prefix. With presence enabled, the full prefixed key must have a non-empty hash tag or no braces. */
        'stream' => (string) env('MURMUR_REDIS_STREAM', 'murmur:events'),
        /** Seconds allowed for a Redis query outside the blocking live read. Increase this for slower Redis round trips. */
        'query_timeout' => (float) env('MURMUR_REDIS_QUERY_TIMEOUT', 5.0),
        /** Milliseconds Redis waits for new events during a live read. A stalled reader is replaced 5 seconds after this wait. */
        'block_ms' => (int) env('MURMUR_REDIS_BLOCK_MS', 5000),
    ],

    /**
     * Dispatch best-effort connection lifecycle events in the worker process.
     * Connection IDs are supplied or reused by clients and can identify several streams.
     */
    'lifecycle' => [
        /** Whether to notify Laravel listeners of open and closed SSE connections. */
        'enabled' => $setting('MURMUR_LIFECYCLE_EVENTS', false),
        /** Maximum number of records waiting to be sent to the worker. */
        'buffer' => $setting('MURMUR_LIFECYCLE_BUFFER', 1000),
        /** Maximum number of records sent in one worker message. */
        'batch' => $setting('MURMUR_LIFECYCLE_BATCH', 100),
        /** Seconds between flush ticks. Full batches can also follow an acknowledgement. */
        'interval' => $setting('MURMUR_LIFECYCLE_INTERVAL', 1.0),
        /** Seconds to wait before reporting a late lifecycle acknowledgement. The worker slot stays occupied. */
        'timeout' => $durationSetting('MURMUR_LIFECYCLE_TIMEOUT', 10.0),
    ],

    /**
     * Store each server's most recent metrics snapshot. The recorder is
     * disabled until a store is selected.
     */
    'metrics' => [
        /** Metrics store name: database, redis, cache, or a registered custom store. */
        'store' => $setting('MURMUR_METRICS_STORE'),
        /** Seconds between snapshot ticks. Busy ticks coalesce with lifecycle delivery enabled and are otherwise skipped. */
        'interval' => $durationSetting('MURMUR_METRICS_INTERVAL', 15.0),
        /** Age in seconds at which readers consider the snapshot stale. Must exceed the interval. */
        'ttl' => $durationSetting('MURMUR_METRICS_TTL', 60),
        /** Seconds to wait before reporting a late metrics acknowledgement. The worker slot stays occupied. */
        'timeout' => $durationSetting('MURMUR_METRICS_TIMEOUT', 10.0),
        /** Identifier shared by metrics snapshots and lifecycle events. Defaults to the hostname and listening port. */
        'node' => $setting('MURMUR_NODE'),
        /** Comma-separated metric names to record. Leave empty to record all metrics. */
        'only' => array_values(array_filter(array_map(trim(...), explode(',', (string) $setting('MURMUR_METRICS_ONLY', ''))), fn (string $name): bool => $name !== '')),
        /** Database store settings. */
        'database' => [
            /** Name of the database connection, or null for the application default. */
            'connection' => $setting('MURMUR_METRICS_DB_CONNECTION'),
            /** Table to create and use for metrics. */
            'table' => $setting('MURMUR_METRICS_DB_TABLE', 'murmur_metrics'),
        ],
        /** Redis store settings. */
        'redis' => [
            /** Laravel Redis connection to use. */
            'connection' => $setting('MURMUR_METRICS_REDIS_CONNECTION', 'default'),
            /** Hash key before Laravel applies the Redis prefix. */
            'key' => $setting('MURMUR_METRICS_REDIS_KEY', 'murmur:metrics'),
        ],
        /** Cache store settings. */
        'cache' => [
            /** Name of the Laravel cache store, or null for the application default. */
            'store' => $setting('MURMUR_METRICS_CACHE_STORE'),
            /** Prefix for the cache entries holding snapshots and their index. */
            'prefix' => $setting('MURMUR_METRICS_CACHE_PREFIX', 'murmur:metrics:'),
        ],
    ],
];
