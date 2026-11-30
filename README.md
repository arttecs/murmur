<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/arttecs/murmur/main/art/logo-dark.svg">
    <img src="https://raw.githubusercontent.com/arttecs/murmur/main/art/logo-light.svg" alt="Murmur" width="300">
  </picture>
</p>

[![Tests](https://github.com/arttecs/murmur/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/arttecs/murmur/actions/workflows/tests.yml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/arttecs/murmur/badge)](https://scorecard.dev/viewer/?uri=github.com/arttecs/murmur)
[![Packagist Version](https://img.shields.io/packagist/v/arttecs/murmur)](https://packagist.org/packages/arttecs/murmur)
[![npm Version](https://img.shields.io/npm/v/%40arttecs%2Fmurmur)](https://www.npmjs.com/package/@arttecs/murmur)
[![PHP Version](https://img.shields.io/packagist/dependency-v/arttecs/murmur/php)](https://packagist.org/packages/arttecs/murmur)
[![Documentation](https://img.shields.io/badge/docs-Murmur-blue)](https://murmur.arttecs.com/docs/)
[![License](https://img.shields.io/github/license/arttecs/murmur)](LICENSE)

Murmur is a ReactPHP Server-Sent Events (SSE) server with a Laravel bridge. An SSE subscription can stay open for minutes or hours. When Laravel serves the stream directly through PHP-FPM, that connection holds a worker for its lifetime. Murmur keeps subscriptions in a separate, long-running process. Laravel publishes events over HTTP or Redis and continues serving requests with its workers available.

- **[No held workers.](https://murmur.arttecs.com/docs/)** Subscriptions live in one event-loop process; PHP-FPM and Octane workers stay free.
- **[Laravel broadcasting.](https://murmur.arttecs.com/docs/broadcasting/)** A `murmur` broadcaster, private channels authorized by Laravel's own `/broadcasting/auth`, `toOthers()`, and a [Laravel Echo connector](https://murmur.arttecs.com/docs/laravel-echo/).
- **[Live channel changes.](https://murmur.arttecs.com/docs/wire-protocol/)** Join and leave channels on an open connection, and renew private channel tokens without reconnecting.
- **[Replay on reconnect.](https://murmur.arttecs.com/docs/wire-protocol/#replay)** Clients resume from their last event ID, and are told when history was lost.
- **[Scales out.](https://murmur.arttecs.com/docs/redis/)** Redis Streams share events and history across any number of Murmur nodes.
- **[Closed by default.](https://murmur.arttecs.com/docs/security/)** Signed publishing, an empty origin allowlist, no metrics route, and optional features off until enabled.
- **[Observable.](https://murmur.arttecs.com/docs/metrics/)** Health and readiness endpoints, Prometheus-format metrics, optional persisted snapshots, and connection lifecycle events.

## Requirements

Murmur requires PHP 8.3 or later and Laravel 12 or 13.
The server runs on Linux and macOS; Windows is not supported.

## Installation

```sh
composer require arttecs/murmur
php artisan murmur:install
```

The installer publishes `config/murmur.php` and sets up your application's Murmur environment.

## Quick start

Start the server from your Laravel application directory.

```sh
php artisan murmur:serve
```

Open a public subscription in a separate terminal.

```sh
curl -N 'http://127.0.0.1:8080/sse?topics=news'
```

To subscribe from your browser application, install the client with `npm install @arttecs/murmur` and listen on the `news` channel. If the browser application uses a different origin from the SSE server, add its origin to `MURMUR_ALLOWED_ORIGINS`.

```js
import { Murmur } from '@arttecs/murmur'

const murmur = new Murmur({ url: 'http://127.0.0.1:8080/sse' })

const news = murmur.channel('news')
news.listen('.updated', data => console.log(data))
```

Once the subscription has attached, publish an event from your Laravel application.

```php
use Arttecs\Murmur\Facades\Murmur;

Murmur::publish('news', 'updated', ['title' => 'New release']);
```

## Documentation

Read the [Murmur documentation](https://murmur.arttecs.com/docs/).

- [Installation](https://murmur.arttecs.com/docs/installation/)
- [Quick start](https://murmur.arttecs.com/docs/quick-start/)
- [Configuration](https://murmur.arttecs.com/docs/configuration/)
- [Production](https://murmur.arttecs.com/docs/production/)
- [Security](https://murmur.arttecs.com/docs/security/)
- [Wire protocol](https://murmur.arttecs.com/docs/wire-protocol/)
- [Migrating from Laravel Reverb](https://murmur.arttecs.com/docs/migrate-from-reverb/)
- [Compatibility and public API](https://murmur.arttecs.com/docs/compatibility/)

## Tab exclusion wire protocol

Servers that support tab exclusion advertise `tab-exclusion` in `murmur.connected`. A client can then send `<connection id>.<tab>` as its Laravel `X-Socket-ID`, where `<tab>` is 16 lowercase hexadecimal characters. Publish APIs accept the same value in `except`, including single and multi-topic HTTP requests. A plain connection ID excludes every stream with that ID.

A suffixed socket ID delivers the event to every subscribed stream. Streams with the matching connection ID receive a server-set `except_tab` alongside `topic` and `data`. A shared-stream client uses that marker to skip delivery to the named tab. Other streams receive the usual envelope. Replay follows the same rule and preserves the event ID. Fields provided by publishers stay inside `data`.

During a mixed-version Redis deployment, nodes on the previous release exclude every tab of the acting connection.

## Whisper wire protocol

Set `MURMUR_CLIENT_EVENTS=true` alongside live subscriptions to enable client events with the HTTP or Redis driver. Client events with an application subscription relay require either the supervised HTTP driver or Redis fan-out. Redis nodes need synchronized clocks within one minute of each other. Receivers discard messages dated more than 60 seconds in the past or future and log the observed skew at most once per minute. Enabled streams advertise `whisper` in the `murmur.connected` capabilities. Send `POST /sse/whisper` with the stream's control credential as `Authorization: Bearer <control>` and a JSON body such as `{"topic":"private-room","event":"client-typing","data":{"active":true}}`. Browser preflights use the same CORS policy as subscriptions. Whispers require an attached stream with current token coverage for the requested private or presence topic.

A whisper arrives as an SSE event named `client-<name>` without an `id`. Its JSON envelope contains `topic`, `data`, and `whisper: true`. Presence whispers also carry `member` when the owner has a signed member ID. Only the server sets the top-level `whisper` marker and `member`. A published event may use the same event name and keeps its payload under `data`. Whispers skip the sending stream, reach other eligible streams including other tabs, and never enter the replay log.

202 means the whisper was accepted; delivery is best effort and a whisper can be lost if the Redis fan-out fails after acceptance.

The endpoint returns `400` for invalid requests, `401` with a Bearer challenge for invalid credentials, `403` for refused origins or topics, `404` when disabled or the owning stream cannot be found, `409` before attachment, `413` for oversized bodies, `429` with `Retry-After` when rate limits are reached, and `503` when draining or when the whisper transport is known unavailable.

Configure the body limit with `MURMUR_MAX_WHISPER_BYTES` (default 4096), the per-stream rate with `MURMUR_WHISPERS_PER_MINUTE` (default 300), and the per-node send rate with `MURMUR_WHISPER_SENDS_PER_MINUTE` (default 6000). The body limit must be at least 64 bytes and cannot exceed `MURMUR_MAX_PAYLOAD_BYTES` when enabled. Both rates range from 1 to 1,000,000. The Redis relay uses dedicated `<relay prefix>:<node>:whisper` channels for forwarded requests and replies, with a per-sender admission budget on the receiving node. With a custom relay, forwarded whispers share its transport. On supervised HTTP workers, whispers are forwarded and fanned out only through the supervisor on the same host. Redis fan-out uses the shared `<relay prefix>:whisper` channel. Receivers use the topic prefix to skip messages for unsubscribed topics and authenticate it against the signed payload before delivery. Track HTTP responses, delivered frames, and drops with `murmur_whispers_total`, `murmur_whispers_delivered_total`, and `murmur_whispers_dropped_total`.

## Presence wire frames

Presence topics require a signed member token even when the server does not advertise `presence` in `murmur.connected`. Without that capability, the topic delivers ordinary events without a member list. A member is `{"id":"<string>","info":<optional JSON value>}`.

- `murmur.presence.joined` and `murmur.presence.left` are numbered events. Their frame data is `{"topic":"<topic>","data":{"id":"<string>","info":<optional JSON value>}}`. A left event carries only `id` inside `data`. Joined adds or replaces a member by ID and left removes by ID. A subscriber receives its own joined event under the same rules as other joined events. Transitions can arrive before the first snapshot. The client buffers them without treating its list as authoritative. A left event can arrive for an ID absent from the list and is ignored.
- `murmur.presence.members` is unnumbered. Its frame data has top-level `topic`, `members`, `position`, and zero-based `part` fields, plus `more: true` on every intermediate part. The final part omits `more`. All parts carry the same position. Each frame is capped at the smaller of 65,536 bytes and one eighth of the connection buffer. A new `part: 0` discards any incomplete series for the topic.
- A snapshot takes effect on its final part. The client replaces the member list, then reapplies retained transitions with IDs greater than `position`. The position can be null only when the log is empty. The client then takes the snapshot as is and clears its kept events. Compare IDs numerically as `<ms>-<seq>`, first by milliseconds and then by sequence. Retain the last 1,024 transitions per topic, deduplicated by ID, across reconnects of the same client. Once a snapshot takes effect, ignore subsequent transitions at or below its position.
- The server writes at most 512 transitions for that topic between issuing a join and writing the snapshot’s final part. This leaves half the client tail as margin. If the bound would be exceeded, the server abandons the incomplete series and retries with backoff, restarting at `part: 0`. A series that never finishes never replaces the current list.
- Snapshots can arrive unsolicited after a live log gap or node recovery. A live change can emit a snapshot before its HTTP response. A replay gap on a new stream needs no client action for presence. Initial joins run after replay and receive a fresh snapshot once the join succeeds.
- `murmur.presence.failed` is unnumbered and contains top-level `topic` and `reason`. The client keeps its current list. The server suppresses repeat frames for a reason until the state changes. After `full`, the application can remove the topic and add it again to retry. An initial `full` leaves the list uninitialized until a snapshot arrives. The server retries `unavailable` with backoff and sends a snapshot on success.
- A renewal with a different member ID removes the topic and returns HTTP 200 with the topic in `denied`. If no topic remains, the response includes `topics: []` and the server ends the stream as expired. The old membership normally leaves after grace. If the same connection adds the topic back with a different member during grace, the old member leaves immediately before the new member joins.

Laravel uses the channel callback registered for the unprefixed name. Array results provide member info. Other truthy results provide the member identity alone. All Redis workers must share the presence limits. With Redis and presence enabled, the payload limit must fit a maximal joined event, and a queue that makes no snapshot progress for 60 seconds closes as `slow_consumer`.

## Changelog

See the [changelog](CHANGELOG.md).

## Contributing

Send code contributions to this repository and documentation changes to [arttecs/murmur-docs](https://github.com/arttecs/murmur-docs). See the [contributing guide](CONTRIBUTING.md) and [code of conduct](CODE_OF_CONDUCT.md).

## Security

Report vulnerabilities privately following the [security policy](SECURITY.md).

## License

Murmur is released under the [MIT License](LICENSE).
