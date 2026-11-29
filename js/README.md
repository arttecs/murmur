<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/arttecs/murmur/main/art/logo-dark.svg">
    <img src="https://raw.githubusercontent.com/arttecs/murmur/main/art/logo-light.svg" alt="Murmur" width="300">
  </picture>
</p>

# Murmur JavaScript client

Subscribe to public, private, and presence Laravel channels over Server-Sent Events with the Murmur JavaScript client.

Install the ESM-only package with npm.

```sh
npm install @arttecs/murmur
```

## Subscribe to a channel

Create a client with your Murmur server's SSE endpoint.

```js
import { Murmur } from '@arttecs/murmur'

const murmur = new Murmur({ url: 'https://events.example.com/sse' })

const news = murmur.channel('news')
news.listen('.updated', data => console.log(data))
```

The `transport` option defaults to `'auto'`, which uses fetch streaming when supported and falls back to EventSource for older servers. Set it to `'fetch'` or `'eventsource'` to select explicitly. Providing an `EventSource` constructor selects EventSource in auto mode.

Use `streamFetch` to customize fetch streaming and subscription change requests. The `fetch` option configures authorization requests. Tools that wrap global `fetch` see a long-lived streaming response when the client uses the default implementation.

For a page on another origin, add the page’s origin to the server’s `MURMUR_ALLOWED_ORIGINS` to allow preflight requests for `POST /sse` and `POST /sse/subscriptions`.

When the server advertises live subscriptions, joins, leaves, and private token renewals share the open stream. `subscriptionTimeoutMs` defaults to 5000. If a join or leave cannot be applied live, the client reconnects with the desired channels. `stats().subscriptionChanges` counts requests sent, including retries, and `stats().subscriptionFallbacks` counts changes that triggered a reconnect.

## Sharing one connection between tabs

Set `shareAcrossTabs: true` to share channel subscriptions across tabs. Pass the same option to Laravel Echo when using `MurmurConnector`.

```js
const murmur = new Murmur({
  url: 'https://events.example.com/sse',
  authEndpoint: '/broadcasting/auth',
  shareAcrossTabs: true,
})
```

Sharing requires a browser document in a secure context with Web Locks and BroadcastChannel. Browsers without them, workers, and Node use their own connection. The default group key is derived from the stream URL, auth endpoint, and namespace. Only tabs on the same origin that represent the **same authenticated user** should share a key. The leader authorizes and renews subscriptions using its credentials, including channels joined by followers. Use `shareAcrossTabs: { key: 'account-123' }` to isolate groups for different accounts or authorization contexts. Use an application identifier as the key and keep credentials out of it.

One tab holds the stream for the union of the group's subscriptions. The other tabs retain their own listeners, presence rosters, and whisper promises. `stats().sharing` reports `off`, `unsupported`, `leader`, or `follower`. The leader also reports `stats().tabs`, including itself. Followers mirror the shared stream status and retain their own subscription counts and replay cursors.

When the leader closes or enters the back/forward cache, another tab can take over. Tabs that reload during this handoff discover the replacement once it is ready. Reauthorization requests made during the handoff are retained. A follower that stops hearing from the leader probes it after the heartbeat watchdog expires. If the leader stays silent during a randomized grace period, a follower takes over. Set `heartbeatTimeoutMs: false` to disable takeover from a frozen leader. When the browser sends a `freeze` event, the leader releases its lock. The new leader waits 150 ms to collect replay cursors, reopens from the oldest live tab's cursor, and each tab skips events it has already handled. Replay remains subject to the server's retention and replay limits. A frozen leader can keep its connection open until its tab runs again or the browser closes it. At server capacity, a takeover retries and waits for a free slot like any new connection. `closeWhenHiddenMs` suspends the stream only while all participating tabs are hidden.

Each participating tab holds its own Web Lock. The leader checks those locks once per second to remove tabs that disappear and checks again at takeover. Background timer throttling can delay announcements without affecting membership when `navigator.locks.query()` is available. Without it, tabs announce once per second and expire after eight seconds of silence if last seen visible, or 90 seconds if last seen hidden. A background leader's own watchdog can also run late. A visible follower can probe it and take over if it stays silent. A returning tab can catch up from the leader's buffer, which holds up to 256 numbered frames and 512 KiB of estimated frame data. If its cursor is older than the buffer or one of its topics left the union while it was away, that tab alone receives a `gap` notification so the application can refetch its data.

When a shared stream announces a connection ID with `tab-exclusion`, Murmur and Echo return a tab-suffixed socket ID. They retain the suffix while that ID reconnects, until the stream announces the ID without the capability or the client discards the ID. Send it as `X-Socket-ID` so Laravel's `toOthers()` excludes the acting tab while the other tabs still receive the event. Echo's axios interceptor uses this value. Custom fetch interceptors can read `echo.socketId()` per request. On older servers, `toOthers()` excludes every tab sharing the connection. An event a tab excluded itself from immediately before a leader change can reach that tab after the change.

The leader sends followers' whispers using its control credential and loops accepted whispers to the other tabs. Locally looped whispers have no member metadata. Browser tabs on different origins, worker-based sharing, and the independent streams opened by `client.stream(url)` are outside the shared group.

## Liveness

Murmur resumes from the last replay cursor when an open stream goes quiet. Automatic watchdog timing requires a server that advertises `heartbeat`. The timeout is twice that interval plus five seconds. A numeric `heartbeatTimeoutMs` also enables the watchdog against older servers. Their idle heartbeats are SSE comments, so the client will reconnect idle streams when the timeout elapses. Heartbeats and other delivered stream events refresh the deadline, including on independent streams opened with `client.stream(url)`. The shared connection reports inactivity retries in `stats().staleReconnects`.

When browser lifecycle events are available, the shared connection can skip the client's retry delay on network recovery or when the page becomes active. A server `Retry-After` delay still applies, up to `maxRetryMs`. It suspends when the page enters the back/forward cache and resumes on restore, retaining subscriptions and the replay cursor.

| Option | Default | Behavior |
| --- | --- | --- |
| `heartbeatTimeoutMs` | Derived from the server heartbeat | Set a positive timeout in milliseconds or use `false` to disable all staleness-based reconnects. |
| `closeWhenHiddenMs` | `false` | Set a positive delay in milliseconds to suspend the shared connection while hidden and resume when visible. |
| `lifecycle` | Enabled | Set to `false` to disable browser network and page lifecycle handling. |

## Presence channels

Join with the same authorization configuration as a private channel. Laravel's `/broadcasting/auth` endpoint issues a signed member token for the topic.

```ts
const room = client.presence('room')
room.here(members => console.log(members))
  .joining(member => console.log('joined', member))
  .leaving(member => console.log('left', member))
  .presenceError(({ reason }) => console.log(reason))
  .listen('.updated', data => console.log(data))

const current = room.members()
```

Before the first complete snapshot, the client buffers transitions and exposes an empty list. When the final part arrives, it reapplies up to 1,024 distinct transitions newer than the snapshot position in numeric event ID order. A null position applies the snapshot as is and clears the retained transitions.

The first snapshot fires `here`. A later `here` registration receives a copy of the current list on a microtask. Later snapshots, including after reconnect, report member differences through `joining` and `leaving`. Members have a string `id` and optional `info`. Replacing an existing member’s info emits `leaving` with the old member followed by `joining` with the updated member.

The server controls the maximum member count and info size. An initial `full` leaves the roster uninitialized, and the application can leave and join again to retry. An `unavailable` error preserves the list while the server retries. A stream without the presence capability reports `unsupported` once for each channel instance and continues delivering ordinary broadcasts. The last known list remains frozen until a capable stream sends a snapshot. Leaving clears the list and replay tail.

Laravel Echo uses `echo.join('room')` with `here`, `joining`, `leaving`, and `error`. Membership callbacks receive the info object when it is a plain object, `{ id, info }` for other info values, and `{ id }` when info is absent.

## Laravel Echo

Install Murmur and Laravel Echo 2.6.3 or a later 2.x release.

```sh
npm install @arttecs/murmur laravel-echo@^2.6.3
```

Pass `MurmurConnector` as the Echo broadcaster.

```js
import Echo from 'laravel-echo'
import { MurmurConnector } from '@arttecs/murmur/echo'

const echo = new Echo({
  broadcaster: MurmurConnector,
  url: 'https://events.example.com/sse',
  authEndpoint: '/broadcasting/auth',
})

echo.private('orders.1')
  .listen('OrderShipped', event => console.log(event))
```

## Client events

On a private or presence channel, register a whisper listener and send a client event after the channel attaches.

```js
const room = client.presence('room')
room.listenForWhisper('typing', (data, { member }) => {
  console.log(member, data.active)
})
const accepted = await room.whisper('typing', { active: true })
room.stopListeningForWhisper('typing')
```

`whisper()` resolves to `true` when the server returns `202`. It resolves to `false` when the stream lacks the capability, the request fails, or a newer pending payload supersedes it. Each channel and event name can have one request in flight and one pending payload. A failed send keeps the stream open. Calling `whisper()` on a public channel throws a `TypeError`.

Both transports send whispers through `POST /sse/whisper` using the connection's control credential. The wire name starts with `client-` and the SSE envelope has `topic`, `data`, and `whisper: true`, with an optional signed `member` ID on presence channels. Only the server sets the top-level marker and member field. Ordinary listeners and whisper listeners can use the same wire name and receive their respective frames. Whispers refresh stream activity and are excluded from `stats().events`. The core client adds `client-` only when the name does not already start with it. Native public channels throw a `TypeError` for both `whisper()` and `listenForWhisper()`.

Echo private and presence channels expose chainable `whisper`, `listenForWhisper`, and `stopListeningForWhisper` methods. The previous send and listen methods were no-ops with a warning. Public Echo channels still warn once with “Murmur client events require a private or presence channel.” Echo always prepends `client-`, so `whisper('client-x', data)` sends `client-client-x`.

Pusher and Reverb can deliver client events to a bound `client-x` handler. Murmur Echo excludes whispers from `listen('.client-x')`. Use `listenForWhisper('x', callback)`, which trusts the server-set marker and passes only `data`. The sender's presence member ID is available as `metadata.member` in the core client's callback.

On servers with subscription relays, enabling client events requires Redis fan-out at startup. Redis nodes need clocks within one minute of each other for whispers. The built-in Redis relay uses dedicated channels for forwarded whispers. With a custom relay, forwarded whispers share its transport.

## Documentation

- [JavaScript client](https://murmur.arttecs.com/docs/javascript/)
- [JavaScript authorization](https://murmur.arttecs.com/docs/javascript-authorization/)
- [Laravel Echo connector](https://murmur.arttecs.com/docs/laravel-echo/)

## License

Murmur is released under the [MIT License](https://github.com/arttecs/murmur/blob/main/js/LICENSE).
