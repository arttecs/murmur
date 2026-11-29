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

## Documentation

- [JavaScript client](https://murmur.arttecs.com/docs/javascript/)
- [JavaScript authorization](https://murmur.arttecs.com/docs/javascript-authorization/)
- [Laravel Echo connector](https://murmur.arttecs.com/docs/laravel-echo/)

## License

Murmur is released under the [MIT License](https://github.com/arttecs/murmur/blob/main/js/LICENSE).
