# Changelog

All notable changes to this project are documented in this file. The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

## 0.2.0 - 2026-11-30

### Added

- Share one JavaScript client stream across same-origin browser tabs with opt-in `shareAcrossTabs`, including Laravel Echo, leader takeover, and tab-scoped sender exclusion with single and replicated HTTP workers. Returning tabs catch up from a bounded buffer and receive an individual gap notification when their cursor is too old.
- Report the browser sharing role in `stats().sharing` and the group size in the leader’s `stats().tabs`.
- Accept tab-suffixed socket IDs for sender exclusion. Advertise `tab-exclusion` in `murmur.connected` and send a server-set `except_tab` field on matching streams during live delivery and replay.
- Expose `Event::$exceptConnection` and `Event::$exceptTab` for the parsed exclusion and `Event::excludes()` to check whether a connection should skip the event.
- During a mixed-version Redis deployment, nodes on the previous release exclude every tab of the acting connection.
- Enable ephemeral client events on private and presence channels. `MURMUR_CLIENT_EVENTS` defaults to `false`. Enable it on HTTP or Redis servers with live subscriptions. Both JavaScript transports and Laravel Echo support whispers.
- Send whispers to `POST /sse/whisper`. It returns `202` when accepted, `400` for invalid requests, `401` with a Bearer challenge for invalid credentials, `403` for refused origins or topics, `404` when disabled or the stream or its worker is missing, `409` before attachment, `413` for oversized bodies, `429` with `Retry-After` when rate-limited, and `503` when draining or the whisper transport is known unavailable. 202 means the whisper was accepted; delivery is best effort and a whisper can be lost if the Redis fan-out fails after acceptance.
- Set `MURMUR_MAX_WHISPER_BYTES` to the body limit in bytes (default 4096, minimum 64, maximum `MURMUR_MAX_PAYLOAD_BYTES` when enabled). Set `MURMUR_WHISPERS_PER_MINUTE` for the per-stream rate (default 300) and `MURMUR_WHISPER_SENDS_PER_MINUTE` for the node forwarding, sender admission, and fan-out budgets (default 6000). Both rates accept integers from 1 to 1,000,000.
- Advertise the `whisper` capability on enabled streams. Whisper frames carry the server-set `whisper: true` marker and an optional signed `member` ID on presence topics.
- Track whisper responses with `murmur_whispers_total{status}` using the HTTP status codes above, delivered frames with `murmur_whispers_delivered_total`, and drops with `murmur_whispers_dropped_total{reason}`. Drop reasons are `stale`, `publish`, `budget`, `slow`, and `unauthenticated`.
- Use dedicated Redis channels for forwarded whispers. With a custom relay, forwarded whispers share its transport. On supervised HTTP workers, whispers are forwarded and fanned out only through the supervisor on the same host.
- Add `client.presence(name)` with member snapshots, membership callbacks, and presence errors on both JavaScript transports.
- Support Laravel Echo `join(name)` with presence callbacks and Echo user info payloads.
- Count joined presence channels in `stats().presenceChannels`.
- Pass a member to `Murmur::token()` or `Stream::url()`. Custom authorizers can pass a `Member` as `Grant::$member`.
- Send unnumbered `murmur.presence.members` frames with top-level `topic`, `members`, `position`, zero-based `part`, and `more: true` on intermediate chunks. The final chunk omits `more` and replaces the list. A member is `{"id":"<string>","info":<optional JSON value>}`. A new `part: 0` discards an incomplete series. Each chunk is capped at 65,536 bytes or one eighth of the connection buffer, whichever is smaller.
- Send numbered `murmur.presence.joined` and `murmur.presence.left` events as `{"topic":"<topic>","data":{"id":"<string>","info":<optional JSON value>}}`. Joined adds or replaces by ID, including the subscriber’s own join. Left carries only `id` in `data` and removes by ID. The client keeps the last 1,024 transitions per topic, deduplicated by ID, across reconnects of the same client. After a final snapshot chunk, it reapplies retained transitions above `position` in numeric `<ms>-<seq>` order. A null position means an empty log. Apply the snapshot as is and clear the retained tail. Ignore later transitions at or below the snapshot position.
- Allow at most 512 transitions for the topic between issuing a join and writing the final snapshot chunk, leaving half the client tail as margin. If the bound would be exceeded, abandon the series and restart at `part: 0` after backoff. A new stream gets a fresh snapshot after replay, including after a replay gap. Snapshots can arrive unsolicited after live log gaps or node recovery, and before the HTTP response to a live change.
- Keep the current list on `murmur.presence.failed`. The server suppresses repeat reasons until the state changes. An application can leave and rejoin to retry after `full`. `unavailable` retries automatically and sends a snapshot on success.
- Support signed presence subscriptions with the HTTP and Redis drivers. A member's info is fixed when the member joins a channel and updates only after the member has fully left. Renewal with a different member ID removes the topic, reports it in `denied`, and ends the stream when no topic remains. Re-adding a different member on the same connection ends the old member’s grace early.
- Configure presence with `MURMUR_PRESENCE`, `MURMUR_PRESENCE_MAX_MEMBERS`, `MURMUR_PRESENCE_MAX_MEMBER_BYTES`, and `MURMUR_PRESENCE_LEAVE_GRACE`. The server's Redis credentials need `EVALSHA`, `EVAL`, `TIME`, `XADD`, `XREVRANGE`, `HGET`, `HSET`, `HDEL`, `HGETALL`, `HVALS`, `HLEN`, `HINCRBY`, `SADD`, `SREM`, `SCARD`, `SRANDMEMBER`, `ZADD`, `ZSCORE`, `ZRANGEBYSCORE`, `ZREM`, `HSETNX`, and `EXPIRE`. All Redis workers must share the presence limits. A snapshot queue that makes no progress for 60 seconds closes as `slow_consumer`.
- Advertise the heartbeat interval in seconds as `heartbeat` on `murmur.connected`.
- Reconnect silent JavaScript streams with a heartbeat watchdog. Configure it with `heartbeatTimeoutMs` and track shared reconnections in `stats().staleReconnects`.
- Resume the shared JavaScript connection on network recovery and page lifecycle events, including back/forward cache restores. Set `closeWhenHiddenMs` to suspend while hidden or `lifecycle: false` to disable these signals.
- Run multiple SSE server processes on one port with `murmur:serve --workers=N` or `MURMUR_WORKERS` (default 1). Both the `http` and `redis` drivers support multiple workers. With the `http` driver, the supervisor sequences publishes and routes live subscription changes when no application relay is configured. Every worker keeps a full copy of the retained event history. Server limits apply per process, except the presence member limit, which the `http` driver enforces across workers. The supervisor reserves the listening address, restarts failed workers, and exits with an error if none becomes ready within 60 seconds of an outage. Presence membership and client events work across workers with both drivers. HTTP workers always route whispers to other workers on the same host through the supervisor, including when an application relay is configured. The supervisor releases the presence memberships held by a worker that exits without waiting for the leave grace period, in batches every 100 ms, sized so that workers keeping up with the log are not pushed past the retained history. Until released they stay in snapshots and count toward `MURMUR_PRESENCE_MAX_MEMBERS`.
- Supervised HTTP publishes return 503 when the server did not append the event and a retry is safe. HTTP 504 indicates an unknown outcome, and a retry may duplicate the event. The HTTP publisher sends its timeout in milliseconds as `X-Murmur-Publish-Timeout` when it is positive, finite and at most five seconds. The worker ignores hints below 100 ms.
- `PublishFailed` classifies failures: `isSafeToRetry()` is true when the whole publish call can be repeated without duplicating events, `hasUnknownOutcome()` is true when the failed request may have been accepted, and `acceptedTopics()` lists the topics confirmed by earlier requests of a split publish. Transport failures keep exception code 0.
- Publish one event to multiple topics with `Murmur::publishToTopics()` or a signed HTTP request containing `topics`. Configure the HTTP batch limit with `MURMUR_MAX_TOPICS_PER_PUBLISH` (default 100).
- Schedule PHP cycle collection with `MURMUR_GC_INTERVAL` and report collected cycles in `murmur_gc_collected_cycles_total`.
- Configure the listen backlog with `MURMUR_BACKLOG` (default 4096) to handle bursts of connections.
- Open SSE streams with JSON subscriptions and tokens via `POST /sse`, so tokens stay out of the URL and the topic list is no longer bound by its length.
- Change topics and renew tokens on an open stream via `POST /sse/subscriptions`. Configure the endpoint with `MURMUR_LIVE_SUBSCRIPTIONS`, the per-stream rate with `MURMUR_SUBSCRIPTION_CHANGES_PER_MINUTE`, and the body size with `MURMUR_MAX_SUBSCRIPTION_BYTES`.
- The Redis driver relays live subscription changes to the node holding the stream, in messages authenticated with the shared server secret. Configure reply deadlines with `MURMUR_RELAY_TIMEOUT`, channel namespacing with `MURMUR_REDIS_RELAY_PREFIX`, and the outbound budget of each node with `MURMUR_RELAY_SENDS_PER_MINUTE` (default 6000). Track relay health and timeouts with `murmur_relay_healthy` and `murmur_relay_timeouts_total`.
- Register a custom `SubscriptionRelay` through `Murmur::relayUsing()`. The package provides a PHPUnit conformance test case.
- The `murmur.connected` frame announces `capabilities` and includes a `control` credential when live changes are enabled.
- Call the configured `SubscriptionAuthorizer` for live changes. For tokenless changes, the authorizer receives `null` and only the requested public topics, when present.
- Report live changes with `murmur_subscription_changes_total` and `murmur_subscription_changes_served_total`.
- Dispatch a `SubscriptionsChanged` event when an active stream changes topics and lifecycle events are enabled.

### Changed

- Echo's private and presence `whisper` and `listenForWhisper` methods now send and receive client events. They previously did nothing and warned. Public channels still warn once with “Murmur client events require a private or presence channel.” Unlike a bound `client-x` handler in Pusher or Reverb, Murmur Echo's `listen('.client-x')` excludes whispers. `listenForWhisper('x', callback)` trusts the server-set marker and passes only `data`. The core listener also exposes the member ID in its metadata.
- Exclude whispers from `stats().events`. Native public channels throw a `TypeError` from `whisper()` and `listenForWhisper()`. Echo always prepends `client-` to whisper names.
- Refuse startup with client events enabled when live subscriptions are disabled, `MURMUR_MAX_WHISPER_BYTES` exceeds `MURMUR_MAX_PAYLOAD_BYTES`, or a configured relay lacks Redis fan-out outside supervised HTTP workers. Keep Redis nodes' clocks within one minute of each other for whisper delivery. Receivers log the observed clock skew on a stale drop at most once per minute.
- With Redis and presence enabled, `MURMUR_MAX_PAYLOAD_BYTES` must fit a maximal joined event. The minimum is 2,459 bytes with the default member size limit.
- With presence enabled, which is the default, the server refuses to start when `MURMUR_MAX_BUFFER_BYTES` is below eight times the member size limit plus 768 bytes: 22,528 bytes with the default limits. Raise the buffer, lower `MURMUR_PRESENCE_MAX_MEMBER_BYTES`, or set `MURMUR_PRESENCE=false`.
- With Redis and presence enabled, the server refuses to start unless the full stream key contains a non-empty hash tag or no braces. Presence keys are derived from it so they share its cluster slot.
- Laravel authorizes presence channels against the callback registered for the channel name with its `presence-` prefix removed, just as private authorization removes `private-`. Array callback results supply member info. Other truthy results supply identity alone. Invalid member data returns 403. Broadcasting to a presence channel succeeds, and `PresenceNotSupported` is deprecated.
- `RedisPublisher` rejects reserved `murmur.*` event names except `murmur.end`.
- `presence-*` topics now require a signed token with a member. This includes subscriptions made with `client.channel('presence-x')`, and Echo `channel('presence-x')` now returns the presence channel. Previously, the server accepted them as public topics. Servers that omit the `presence` capability still deliver ordinary events on these token-protected topics without a member list.
- Send unnumbered `murmur.heartbeat` events in place of SSE comments on idle streams and on streams that are held or behind the log.
- Batch Laravel broadcasts across distinct channels in one HTTP request or Redis command. A channel listed twice in one broadcast is published once. HTTP publishers split a batch that exceeds the server's topic or payload limit and fall back to individual requests when an older server rejects the batch. Redis publishers need permission for `EVAL` in addition to `XADD`.
- Spread SSE heartbeat writes across the configured heartbeat interval to reduce event-loop stalls.
- In-memory replay uses a topic index to find matching events after a reconnect cursor.
- The JavaScript client opens streams with `POST /sse` over fetch by default and joins, leaves and renews tokens on the open stream. It falls back to EventSource for older servers and when the `EventSource` option is set; choose explicitly with the `transport` option.
- `GET /sse` accepts an `Origin` equal to the origin of `MURMUR_PUBLIC_URL` and answers a refused origin with a JSON `origin_not_allowed` body. The status stays 403.
- The server writes plain TCP SSE streams straight to the socket, which lowers the CPU cost of each heartbeat and the delivery latency of large fan-outs, and it keeps less memory per connection. Other listeners keep the previous write path.
- On plain TCP SSE streams, slow-consumer limits, whisper dropping, and presence pacing follow the socket queue. A burst larger than the buffer limit can be delivered while the kernel accepts it. Eviction begins when queued bytes exceed the limit.
- Reduce memory during Redis connection bursts by sharing tail queries for subscriptions without a replay cursor.
- Require Evenement 3.0.2 or later; earlier versions could fail while the server shut down.

### Fixed

- Fix a Redis SSE attachment race that could drop events published immediately after `murmur.connected`.

## 0.1.3 - 2026-11-27

### Changed

- The documentation has moved to the [Murmur website](https://murmur.arttecs.com/docs/) and is maintained in [arttecs/murmur-docs](https://github.com/arttecs/murmur-docs).

## 0.1.2 - 2026-11-27

### Fixed

- On `ext-uv`, a timer cancelled after it was already due could still run. Murmur now ignores such timers: the worker no longer crashes the server after it is reaped, closed servers stop sending heartbeats and sampling lag, a finished request's deadline no longer closes its SSE stream, and a closed Redis log no longer retries or disconnects.

## 0.1.1 - 2026-11-27

### Changed

- The readmes of the package and of the JavaScript client show the Murmur logo.

## 0.1.0 - 2026-11-27

### Added

- ReactPHP SSE server with live subscriptions, heartbeats, bounded event replay, and graceful shutdown.
- Laravel bridge with broadcasting, private channel authorization, and a stream API.
- JavaScript client for subscribing to channels and consuming streams in the browser.
- Redis Streams driver for publishing from Laravel and sharing event history across Murmur nodes.
- Environment variables for all package settings, including Redis timing, shutdown grace, and lifecycle acknowledgement timeout.
- Custom publisher and event log factories registered through `Murmur::extend()`.
- Non-blocking custom subscription authorizers registered through `Murmur::authorizeSubscriptionsUsing()`, with a PHPUnit conformance suite.
- Per-process server metrics read through `Server::metrics()`, with `snapshot()`, `value()`, and `toPrometheus()`. No metrics route is served.
- Opt-in persistence for per-node metrics snapshots in database, Redis, cache, or custom stores registered with `Murmur::extendMetrics()`.
- One long-lived Artisan worker per server with metrics persistence or lifecycle events enabled.
- Opt-in Laravel `ConnectionOpened` and `ConnectionClosed` events, including close reasons, with bounded best-effort delivery outside the SSE event loop.
- `murmur_lifecycle_sent_total` and `murmur_lifecycle_dropped_total` counters.
- `Murmur::metrics()`, `Murmur::metricTotals()`, and the `murmur:status` and `murmur:forget-metrics` commands for reading and managing stored snapshots.
- `Murmur::serving()` to receive the server and its event loop when `murmur:serve` starts.
- PSR-3 logging through an optional Laravel log channel for delivery errors and server lifecycle messages.
- JavaScript client options for retry delays, jitter, token refresh margin, and stream failure limits, with per-stream overrides.
- JavaScript client authorization headers, credentials mode, custom authorizers, and credentialed SSE connections.
- JavaScript client statistics through `stats()`.
- Laravel Echo connector at `@arttecs/murmur/echo` for public and private channels, notifications, and connection status.
- JavaScript connection IDs through `socketId()` and `stats().connectionId`, used by the Echo connector for `X-Socket-ID` and `toOthers()`.
- JavaScript `attached` and `error` client events, `reauthorize()`, per-channel authorization errors, and a read-only `stream.lastEventId` for resuming independent streams.
- Event loop lag metrics and rate-limited warnings, plus a startup notice and socket-limit check for `stream_select`.
- `GET /ready` for live event log readiness and staggered graceful shutdown with SSE reconnect hints.
- `murmur:install` to publish configuration and set the application's environment values for Murmur.
- SSE connection IDs and sender exclusion through Laravel's `toOthers()` and `Murmur::publish()`. Clients can reuse an ID across reconnects, and several streams can share it.
- A `murmur.attached` control frame that advances the cursor to the sampled tail after replay and acknowledges newly joined topics.
- Protocol 1 documentation and the `X-Murmur-Protocol` response header on subscriptions and probes.
- `Murmur::fake()` and PHPUnit conformance suites for event logs and metrics stores.
- Guides for migrating from Reverb, writing drivers, testing applications, and operating Murmur.

### Changed

- Topic names are validated independently of the process locale. They must be 1–200 bytes of valid UTF-8 without commas, ASCII whitespace, C0 control characters, or DEL.
- Private channel authorization uses Laravel's broadcasting route and issues one token per channel.
- The JavaScript client authorizes each private channel through `/broadcasting/auth`, isolates denied channels, retries throttled authorization with `Retry-After`, and budgets the stream URL for its largest reconnect.
- The JavaScript client marks newly joined channels as fresh until the server attaches them, follows numbered heartbeats, backs off with jitter until a stream attaches, and expires independent streams after eight attempts without progress.
- SSE subscriptions can combine several tokens and skip replay for newly joined topics.
- `Contracts\EventLog` gained `onGap()`, `ready()`, and `healthy()` during pre-release development. Custom event logs must implement all three methods. The `since()` method accepts a filter and returns a replay bounded by the sampled tail.
- Event log drivers must deliver events in strictly increasing identifier order across all topics and sample tails that cover events already delivered to listeners. The conformance suite checks both guarantees for numbered heartbeats.
- Murmur supplies the Laravel broadcast connection by default and marks classes outside the supported PHP surface as internal.

### Fixed

- Lifecycle listener failures no longer stop delivery of later events in the same batch.
- Worker acknowledgements use a dedicated pipe so application output reaches the server log.
- Lifecycle delivery flushes queued batches through the shutdown grace period and counts unacknowledged records when the worker stops.
- The worker drops malformed lifecycle records individually, reports their count, and dispatches the remaining records in order.
- Full lifecycle batches flush on the next event-loop tick when the worker is idle.
- Murmur detects worker exit even when a descendant inherits the acknowledgement pipe, closes its pipe watchers before reaping, and logs lifecycle drops at shutdown.
- The worker resets database query duration tracking and peak memory usage between messages.
- Cursorless connections sample the log tail so quiet subscribers can replay from their attach point when it has an ID.
- Custom authorizer grants are validated, duplicate tokens are verified once per request, and distant expiries avoid scheduling timers outside the supported range.
- Conformance suites share a bounded ReactPHP loop waiter and exercise replay snapshots during appends.
- Origin matching normalizes explicit HTTP and HTTPS default ports. The installer derives origins from HTTP and HTTPS application URLs and explains how to add a loopback development port.
