import { createServer, type Server as HttpServer } from 'node:http'
import { EventSource } from 'eventsource'
import Echo from 'laravel-echo'
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest'
import { MurmurConnector } from '../../src/echo'
import { Murmur, type MurmurOptions } from '../../src/index'
import { close, listen, publish, startMixedRedis, startMurmur, tokenFor } from './server'
import { FakeLocks } from '../fake-locks'

/** An observed stream request and response. */
type Attempt = {
  /** The address the client requested. */
  url: URL
  /** The HTTP method of the stream request. */
  method: string
  /** Subscription fields from either wire format. */
  parameters: URLSearchParams
  /** The status returned by the server. */
  status?: number
  /** The cursor sent by the server's attach marker. */
  attached?: string
  /** Aborts the HTTP response without affecting other SSE requests. */
  interrupt: () => void
}

/** The server shared by the integration cases. */
let murmur: Awaited<ReturnType<typeof startMurmur>>

/** The auth endpoint used by the current case. */
let authServer: HttpServer | undefined

/** Clients to close after the current case. */
const clients: Murmur[] = []

/** The deadline and polling interval for client callbacks. */
const waitOptions = { timeout: 3500, interval: 20 }

/** The base retry delay for cases that count terminal stream attempts. */
const streamRetryMs = 25

/** Starts a local authorization endpoint and records the client's JSON requests. */
async function startAuth(
  authorize: (channel: string, attempt: number) => ReturnType<typeof tokenFor> | 403 | Promise<ReturnType<typeof tokenFor> | 403>,
): Promise<{ endpoint: string; requests: unknown[] }> {
  const requests: unknown[] = []
  authServer = createServer(async (request, response) => {
    if (request.method !== 'POST' || request.url !== '/broadcasting/auth') {
      response.writeHead(404).end()
      return
    }

    try {
      let raw = ''
      for await (const chunk of request.setEncoding('utf8')) {
        raw += chunk
      }
      const body: unknown = JSON.parse(raw)
      requests.push(body)
      if (body === null || typeof body !== 'object' || !('channel_name' in body) ||
        typeof body.channel_name !== 'string') {
        response.writeHead(400).end()
        return
      }
      const grant = await authorize(body.channel_name, requests.length)
      if (grant === 403) {
        response.writeHead(403).end()
        return
      }
      response.writeHead(200, { 'Content-Type': 'application/json' }).end(JSON.stringify(grant))
    } catch {
      response.writeHead(500).end()
    }
  })
  const port = await listen(authServer)
  return { endpoint: `http://127.0.0.1:${port}/broadcasting/auth`, requests }
}

/** Creates a client that records real SSE responses and can gate reconnect requests. */
function client(
  transport: NonNullable<MurmurOptions['transport']>,
  options: Partial<MurmurOptions> = {},
  attempts: Attempt[] = [],
  beforeReconnect?: () => Promise<void>,
  origin?: string,
  onChange?: (response: Response) => void,
): Murmur {
  /** Records and forwards an SSE request with an independently interruptible signal. */
  const observe: typeof fetch = async (input, request) => {
    const url = new URL(input instanceof Request ? input.url : input)
    if (url.pathname.endsWith('/whisper')) return fetch(input, request)
    if (url.pathname.endsWith('/subscriptions')) {
      const response = await fetch(input, request)
      onChange?.(response.clone())
      return response
    }
    if (beforeReconnect && attempts.length > 0) {
      await beforeReconnect()
    }
    const parameters = new URLSearchParams(url.search)
    if (request?.method === 'POST') {
      const body = JSON.parse(String(request.body))
      for (const field of ['topics', 'connection', 'fresh']) {
        if (body[field] !== undefined) parameters.set(field, String(body[field]))
      }
      if (body.tokens !== undefined) parameters.set('token', String(body.tokens))
      const cursor = new Headers(request.headers).get('Last-Event-ID')
      if (cursor !== null) parameters.set('lastEventId', cursor)
    }
    const controller = new AbortController()
    const attempt: Attempt = { url, method: request?.method ?? 'GET', parameters, interrupt: () => controller.abort(new Error('SSE connection interrupted')) }
    attempts.push(attempt)
    const signal = request?.signal
      ? AbortSignal.any([request.signal, controller.signal])
      : controller.signal
    const headers = new Headers(request?.headers)
    if (origin !== undefined && request?.method === 'POST') headers.set('Origin', origin)
    const response = await fetch(input, { ...request, headers, signal })
    attempt.status = response.status
    return response
  }

  /** Observes signed GET streams and EventSource multiplexed connections. */
  class ObservedEventSource extends EventSource {
    /** Records the cursor announced by the server on attachment. */
    public constructor(url: string | URL, init?: EventSourceInit) {
      let current: Attempt | undefined
      super(url, {
        ...init,
        fetch: async (url, request) => {
          const response = await observe(url, request)
          current = attempts.at(-1)
          return response
        },
      })
      this.addEventListener('murmur.attached', (event: MessageEvent) => {
        if (current) current.attached = event.lastEventId
      })
    }
  }

  if (transport === 'auto') vi.stubGlobal('EventSource', ObservedEventSource)
  const m = new Murmur({
    url: `${murmur.address}/sse`, EventSource: transport === 'auto' ? undefined : ObservedEventSource, streamFetch: observe, transport, ...options,
  })
  clients.push(m)
  return m
}

/** Builds the URL the Laravel stream bridge issues for a private topic. */
function streamUrl(topic: string, cursor: string, ttl: number): string {
  const { token } = tokenFor([topic], ttl)
  return `${murmur.address}/sse?topics=${encodeURIComponent(topic)}&lastEventId=${encodeURIComponent(cursor)}&token=${encodeURIComponent(token)}`
}

/** Checks that no further request starts across a full retry delay including jitter. */
async function expectNoRetry(attempts: Attempt[], count: number, retryDelay: number): Promise<void> {
  const deadline = performance.now() + retryDelay
  await vi.waitUntil(() => attempts.length > count || performance.now() >= deadline, {
    timeout: retryDelay + 1000,
    interval: 10,
  })
  expect(attempts).toHaveLength(count)
}

beforeAll(async () => {
  murmur = await startMurmur()
}, 10_000)

afterEach(async () => {
  for (const m of clients.splice(0)) m.close()
  vi.unstubAllGlobals()
  if (authServer) {
    await close(authServer)
    authServer = undefined
  }
})

afterAll(async () => {
  await murmur?.stop()
})

describe.each(['fetch', 'eventsource'] as const)('Murmur client and PHP server (%s)', kind => {
  it('delivers the unwrapped payload to a public channel', async () => {
    const connected = vi.fn()
    const updated = vi.fn<(data: unknown) => void>()
    const m = client(kind)
    m.on('connected', connected)
    m.channel('news').listen('.updated', updated)
    await vi.waitFor(() => expect(connected).toHaveBeenCalledExactlyOnceWith(), waitOptions)

    const payload = { headline: 'Meet me at the café', tags: ['local'] }
    await publish(murmur.address, 'news', 'updated', payload)
    await vi.waitFor(() => expect(updated).toHaveBeenCalledExactlyOnceWith(payload), waitOptions)
  })

  it('authorizes a private channel and refuses a topic outside the token grant', async () => {
    const allowed = 'private-orders.42'
    const { endpoint, requests } = await startAuth(() => tokenFor([allowed], 60))
    const connected = vi.fn()
    const shipped = vi.fn<(data: unknown) => void>()
    const authorized = client(kind, { authEndpoint: endpoint })
    authorized.on('connected', connected)
    authorized.private('orders.42').listen('.shipped', shipped)
    await vi.waitFor(() => expect(connected).toHaveBeenCalledExactlyOnceWith(), waitOptions)

    const payload = { order: 42 }
    await publish(murmur.address, allowed, 'shipped', payload)
    await vi.waitFor(() => expect(shipped).toHaveBeenCalledExactlyOnceWith(payload), waitOptions)

    const attempts: Attempt[] = []
    const refused = client(kind, { authEndpoint: endpoint }, attempts)
    const opened = vi.fn()
    const disconnected = vi.fn()
    const received = vi.fn<(data: unknown) => void>()
    refused.on('connected', opened)
    refused.on('disconnected', disconnected)
    refused.private('orders.43').listen('.shipped', received)
    await vi.waitFor(() => expect(disconnected).toHaveBeenCalledExactlyOnceWith(), waitOptions)

    await publish(murmur.address, 'private-orders.43', 'shipped', { order: 43 })
    expect(requests).toEqual([{ channel_name: allowed }, { channel_name: 'private-orders.43' }])
    expect(attempts.map(attempt => attempt.status)).toEqual([403])
    expect(opened).not.toHaveBeenCalled()
    expect(received).not.toHaveBeenCalled()
  })

  it('delivers on multiple private channels with separate tokens when one channel is denied', async () => {
    const { endpoint, requests } = await startAuth(channel =>
      channel === 'private-denied' ? 403 : tokenFor([channel], 60),
    )
    const attempts: Attempt[] = []
    const m = client(kind, { authEndpoint: endpoint }, attempts)
    const connected = vi.fn()
    const unauthorized = vi.fn()
    const denied = vi.fn()
    const first = vi.fn()
    const second = vi.fn()
    m.on('connected', connected)
    m.on('unauthorized', unauthorized)
    m.private('first').listen('.updated', first)
    m.private('denied').listen('.updated', denied)
    m.private('second').listen('.updated', second)
    await vi.waitFor(() => expect(connected).toHaveBeenCalledExactlyOnceWith(), waitOptions)

    await publish(murmur.address, 'private-denied', 'updated', { value: 0 })
    await publish(murmur.address, 'private-first', 'updated', { value: 1 })
    await publish(murmur.address, 'private-second', 'updated', { value: 2 })
    await vi.waitFor(() => expect(second).toHaveBeenCalledExactlyOnceWith({ value: 2 }), waitOptions)

    expect(first).toHaveBeenCalledExactlyOnceWith({ value: 1 })
    expect(denied).not.toHaveBeenCalled()
    expect(unauthorized).toHaveBeenCalledExactlyOnceWith(403, 'denied')
    expect(requests).toHaveLength(3)
    expect(requests).toEqual(expect.arrayContaining([
      { channel_name: 'private-first' }, { channel_name: 'private-denied' }, { channel_name: 'private-second' },
    ]))
    expect(attempts).toHaveLength(1)
    expect(attempts[0]?.parameters.get('topics')).toBe('private-first,private-second')
    expect(attempts[0]?.parameters.get('token')?.split(',')).toHaveLength(2)
    if (kind === 'fetch') {
      expect(attempts[0]?.url.searchParams.has('token')).toBe(false)
      expect(attempts[0]?.url.searchParams.has('topics')).toBe(false)
    }
  })

  it('resolves namespaced and literal channel listeners from real event names', async () => {
    const connected = vi.fn()
    const namespaced = vi.fn<(data: unknown) => void>()
    const literal = vi.fn<(data: unknown) => void>()
    const m = client(kind)
    m.on('connected', connected)
    m.channel('orders').listen('OrderShipped', namespaced).listen('.OrderShipped', literal)
    await vi.waitFor(() => expect(connected).toHaveBeenCalledExactlyOnceWith(), waitOptions)

    await publish(murmur.address, 'orders', 'App\\Events\\OrderShipped', { order: 1 })
    await publish(murmur.address, 'orders', 'OrderShipped', { order: 2 })
    await vi.waitFor(() => expect(literal).toHaveBeenCalledExactlyOnceWith({ order: 2 }), waitOptions)
    expect(namespaced).toHaveBeenCalledExactlyOnceWith({ order: 1 })
  })

  it('renews an expired channel token and replays the missed event exactly once', async () => {
    const topic = 'private-renewal'
    let resume: (() => void) | undefined
    const missedPublished = new Promise<void>(resolve => { resume = resolve })
    const { endpoint, requests } = await startAuth(async (channel, attempt) => {
      if (attempt === 1) {
        return tokenFor([channel], 2)
      }
      await missedPublished
      return tokenFor([channel], 60)
    })
    const attempts: Attempt[] = []
    const connected = vi.fn()
    const disconnected = vi.fn()
    const received = vi.fn<(data: unknown) => void>()
    const m = client(kind, { authEndpoint: endpoint, retryMs: 20 }, attempts)
    m.on('connected', connected)
    m.on('disconnected', disconnected)
    m.private('renewal').listen('.updated', received)

    let firstId: string
    try {
      await vi.waitFor(() => expect(connected).toHaveBeenCalledExactlyOnceWith(), waitOptions)
      firstId = await publish(murmur.address, topic, 'updated', { phase: 'initial' })
      await vi.waitFor(() => expect(received).toHaveBeenCalledExactlyOnceWith({ phase: 'initial' }), waitOptions)
      await vi.waitFor(() => expect(disconnected).toHaveBeenCalledExactlyOnceWith(), waitOptions)

      await publish(murmur.address, topic, 'updated', { phase: 'missed' })
      expect(connected).toHaveBeenCalledTimes(1)
      expect(received).toHaveBeenCalledExactlyOnceWith({ phase: 'initial' })
    } finally {
      resume?.()
    }

    await vi.waitFor(() => expect(connected).toHaveBeenCalledTimes(2), waitOptions)
    const lastId = await publish(murmur.address, topic, 'updated', { phase: 'live again' })
    await vi.waitFor(() => expect(received).toHaveBeenLastCalledWith({ phase: 'live again' }), waitOptions)

    expect(received.mock.calls).toEqual([[{ phase: 'initial' }], [{ phase: 'missed' }], [{ phase: 'live again' }]])
    expect(disconnected).toHaveBeenCalledExactlyOnceWith()
    expect(requests).toEqual([
      { channel_name: topic },
      { channel_name: topic, socket_id: m.socketId() },
      { channel_name: topic, socket_id: m.socketId() },
    ])
    expect(attempts.map(attempt => attempt.status)).toEqual([200, 200])
    expect(attempts[1]?.parameters.get('token')).not.toBe(attempts[0]?.parameters.get('token'))
    expect(attempts[1]?.parameters.get('lastEventId')).toBe(firstId)
    expect(m.stats()).toMatchObject({ connections: 2, events: 3, lastEventId: lastId })
  })

  it('joins a private topic, renews across its original expiry, and leaves without replacing the stream', async () => {
    const topic = `private-live-${kind}`
    const attempts: Attempt[] = []
    const changes: Response[] = []
    const tokens: ReturnType<typeof tokenFor>[] = []
    const m = client(kind, {
      tokenRefreshMarginSeconds: 1,
      authorizer: async topics => {
        const grant = tokenFor(topics, tokens.length === 0 ? 3 : 60)
        tokens.push(grant)
        return grant
      },
    }, attempts, undefined, undefined, response => changes.push(response))
    const attached = vi.fn()
    m.on('attached', attached)
    const received = vi.fn()
    const retained = vi.fn()
    m.channel(`keep-${kind}`).listen('.updated', retained)
    await vi.waitFor(() => expect(attached).toHaveBeenCalledOnce(), waitOptions)
    const joined = vi.fn()
    m.private(`live-${kind}`).listen('.updated', received).onAttached(joined)
    await vi.waitFor(() => expect(joined).toHaveBeenCalledOnce(), waitOptions)
    await publish(murmur.address, topic, 'updated', 'first')
    await vi.waitFor(() => expect(received).toHaveBeenCalledExactlyOnceWith('first'), waitOptions)
    await vi.waitUntil(() => tokens.length === 2 && Date.now() / 1000 > tokens[0]!.expires_at, waitOptions)
    await publish(murmur.address, topic, 'updated', 'renewed')
    await vi.waitFor(() => expect(received).toHaveBeenLastCalledWith('renewed'), waitOptions)
    m.leave(`live-${kind}`)
    await vi.waitFor(() => expect(changes).toHaveLength(3), waitOptions)
    expect(changes.map(response => response.status)).toEqual([200, 200, 200])
    expect(await changes[2]?.json()).toMatchObject({ topics: [`keep-${kind}`], expires_at: null })
    expect(m.stats().subscriptionChanges).toBe(3)
    await publish(murmur.address, `keep-${kind}`, 'updated', 'still connected')
    await vi.waitFor(() => expect(retained).toHaveBeenCalledExactlyOnceWith('still connected'), waitOptions)
    expect(attempts.map(({ status }) => status)).toEqual([200])
    expect(m.stats().subscriptionFallbacks).toBe(0)
  })

  it('skips pre-join history and replays outage events after a new channel attaches', async () => {
    const attempts: Attempt[] = []
    const m = client(kind, { retryMs: 250 }, attempts)
    const first = vi.fn()
    const second = vi.fn()
    const disconnected = vi.fn()
    m.on('disconnected', disconnected)
    m.channel('first-join').listen('.updated', first)
    await vi.waitFor(() => expect(m.socketId()).toBeDefined(), waitOptions)
    await publish(murmur.address, 'first-join', 'updated', 'initial')
    await vi.waitFor(() => expect(first).toHaveBeenCalledExactlyOnceWith('initial'), waitOptions)

    const beforeJoin = await publish(murmur.address, 'second-join', 'updated', 'before join')
    m.channel('second-join').listen('.updated', second)
    await vi.waitFor(() => expect(m.stats().lastEventId).toBe(beforeJoin), waitOptions)
    expect(attempts).toHaveLength(1)
    expect(second).not.toHaveBeenCalled()

    attempts[0]?.interrupt()
    await vi.waitFor(() => expect(disconnected).toHaveBeenCalledExactlyOnceWith(), waitOptions)
    const duringOutage = await publish(murmur.address, 'second-join', 'updated', 'during outage')
    expect(attempts).toHaveLength(1)

    await vi.waitFor(() => expect(second).toHaveBeenCalledExactlyOnceWith('during outage'), waitOptions)
    expect(attempts).toHaveLength(2)
    expect(attempts[1]?.parameters.has('fresh')).toBe(false)
    expect(attempts[1]?.parameters.get('lastEventId')).toBe(beforeJoin)
    expect(m.stats().lastEventId).toBe(duringOutage)

    await publish(murmur.address, 'second-join', 'updated', 'live again')
    await vi.waitFor(() => expect(second).toHaveBeenLastCalledWith('live again'), waitOptions)
    expect(second.mock.calls).toEqual([['during outage'], ['live again']])
  })

  it('delivers private broadcasts through Echo after the SSE request is interrupted', async () => {
    const topic = 'private-echo-orders.42'
    const { endpoint, requests } = await startAuth(channel => tokenFor([channel], 60))
    const connections: AbortController[] = []

    /** Uses real HTTP with a signal that can interrupt the current response. */
    class InterruptibleEventSource extends EventSource {
      /** Opens an SSE connection that the test can interrupt. */
      public constructor(url: string | URL, init?: EventSourceInit) {
        const interrupt = new AbortController()
        connections.push(interrupt)
        super(url, {
          ...init,
          fetch: (url, request) => {
            const signal = request?.signal
              ? AbortSignal.any([request.signal, interrupt.signal])
              : interrupt.signal
            return fetch(url, { ...request, signal })
          },
        })
      }
    }

    const echo = new Echo({
      broadcaster: MurmurConnector,
      url: `${murmur.address}/sse`,
      authEndpoint: endpoint,
      EventSource: InterruptibleEventSource,
      transport: kind,
      streamFetch: (url: RequestInfo | URL, request?: RequestInit) => {
        const interrupt = new AbortController()
        connections.push(interrupt)
        const signal = request?.signal
          ? AbortSignal.any([request.signal, interrupt.signal])
          : interrupt.signal
        return fetch(url, { ...request, signal })
      },
      retryMs: 20,
    })
    const subscribed = vi.fn()
    const received = vi.fn<(payload: unknown) => void>()
    try {
      echo.private('echo-orders.42').listen('OrderShipped', received).subscribed(subscribed)
      await vi.waitFor(() => expect(subscribed).toHaveBeenCalledExactlyOnceWith(), waitOptions)
      await publish(murmur.address, topic, 'App\\Events\\OrderShipped', { order: 42, phase: 'first' })
      await vi.waitFor(() => expect(received).toHaveBeenCalledExactlyOnceWith({ order: 42, phase: 'first' }), waitOptions)

      expect(connections).toHaveLength(1)
      connections[0]?.abort(new Error('SSE connection interrupted'))
      await vi.waitFor(() => expect(subscribed).toHaveBeenCalledTimes(2), waitOptions)
      await publish(murmur.address, topic, 'App\\Events\\OrderShipped', { order: 42, phase: 'second' })
      await vi.waitFor(() => expect(received.mock.calls).toEqual([
        [{ order: 42, phase: 'first' }],
        [{ order: 42, phase: 'second' }],
      ]), waitOptions)

      expect(connections).toHaveLength(2)
      expect(requests).toEqual([{ channel_name: topic }])
    } finally {
      echo.disconnect()
    }
  })

  it('excludes the sender by its announced ID during live delivery and replay', async () => {
    const attempts: Attempt[] = []
    let resumeReconnect: (() => void) | undefined
    const excludedPublished = new Promise<void>(resolve => { resumeReconnect = resolve })
    const beforeReconnect = vi.fn(() => excludedPublished)
    const sender = client(kind, { retryMs: 1 }, attempts, beforeReconnect)
    const recipient = client(kind)
    const disconnected = vi.fn()
    const senderUpdates = vi.fn()
    const recipientUpdates = vi.fn()
    sender.on('disconnected', disconnected)
    sender.channel('exclusion').listen('.updated', senderUpdates)
    recipient.channel('exclusion').listen('.updated', recipientUpdates)
    await vi.waitFor(() => {
      expect(sender.socketId()).toMatch(/^[a-f0-9]{32}$/)
      expect(recipient.socketId()).toMatch(/^[a-f0-9]{32}$/)
    }, waitOptions)

    const id = sender.socketId()
    expect(id).not.toBe(recipient.socketId())
    await publish(murmur.address, 'exclusion', 'updated', 'excluded live', id)
    const firstId = await publish(murmur.address, 'exclusion', 'updated', 'first')
    await vi.waitFor(() => expect(senderUpdates).toHaveBeenCalledExactlyOnceWith('first'), waitOptions)

    attempts[0]?.interrupt()
    try {
      await vi.waitFor(() => expect(beforeReconnect).toHaveBeenCalledExactlyOnceWith(), waitOptions)
      expect(disconnected).toHaveBeenCalledExactlyOnceWith()
      await publish(murmur.address, 'exclusion', 'updated', 'excluded during outage', id)
      expect(attempts).toHaveLength(1)
    } finally {
      resumeReconnect?.()
    }
    await publish(murmur.address, 'exclusion', 'updated', 'second')
    await vi.waitFor(() => {
      expect(senderUpdates).toHaveBeenLastCalledWith('second')
      expect(recipientUpdates).toHaveBeenLastCalledWith('second')
    }, waitOptions)

    expect(attempts).toHaveLength(2)
    expect(attempts[1]?.parameters.get('connection')).toBe(id)
    expect(attempts[1]?.parameters.get('lastEventId')).toBe(firstId)
    expect(senderUpdates.mock.calls).toEqual([['first'], ['second']])
    expect(recipientUpdates.mock.calls).toEqual([
      ['excluded live'], ['first'], ['excluded during outage'], ['second'],
    ])
  })

})

describe('MurmurStream and PHP server', () => {
  it('resumes a stream at the numbered marker when its requested cursor was ahead of the log', async () => {
    const topic = 'private-cursor-correction'
    const tail = await publish(murmur.address, topic, 'entry', 'stored before the join')
    const ahead = '999999999999999999-0'
    const received = vi.fn()
    const attempts: Attempt[] = []
    client('eventsource', { retryMs: 25 }, attempts).stream(streamUrl(topic, ahead, 60)).on('entry', received)
    await vi.waitFor(() => expect(attempts[0]?.attached).toBe(tail), waitOptions)
    expect(attempts[0]?.parameters.get('lastEventId')).toBe(ahead)
    expect(received).not.toHaveBeenCalled()

    attempts[0]?.interrupt()
    await vi.waitFor(() => expect(attempts[1]?.attached).toBe(tail), waitOptions)
    expect(attempts[1]?.parameters.get('lastEventId')).toBe(tail)
    expect(received).not.toHaveBeenCalled()
  })

  it('reports a gap when the stream cursor predates the log', async () => {
    const topic = 'private-gap'
    const gap = vi.fn()
    const received = vi.fn<(data: unknown) => void>()
    const payload = { entry: 'retained' }
    await publish(murmur.address, topic, 'entry', payload)

    client('eventsource').stream(streamUrl(topic, '0-0', 60)).on('gap', gap).on('entry', received)
    await vi.waitFor(() => expect(received).toHaveBeenCalledExactlyOnceWith(payload), waitOptions)
    expect(gap).toHaveBeenCalledExactlyOnceWith()
  })

  it('replays a Laravel stream and stops permanently after its end marker', async () => {
    const topic = 'private-stream'
    const cursor = `${Date.now() - 1000}-0`
    const url = streamUrl(topic, cursor, 60)
    await publish(murmur.address, topic, 'entry', { part: 1 })
    await publish(murmur.address, topic, 'entry', { part: 2 })
    await publish(murmur.address, topic, 'murmur.end', null)

    const attempts: Attempt[] = []
    const delivered: unknown[] = []
    const ended = vi.fn(() => delivered.push('end'))
    const expired = vi.fn()
    client('eventsource', { retryMs: streamRetryMs }, attempts).stream(url)
      .on('entry', data => delivered.push(data))
      .on('end', ended)
      .on('expired', expired)
    await vi.waitFor(() => expect(ended).toHaveBeenCalledExactlyOnceWith(), waitOptions)
    await vi.waitFor(async () => {
      const health = await fetch(`${murmur.address}/health`, { signal: AbortSignal.timeout(1000) })
      expect(await health.json()).toEqual({ status: 'ok', connections: 0 })
    }, waitOptions)
    await expectNoRetry(attempts, 1, streamRetryMs * 2)

    expect(delivered).toEqual([{ part: 1 }, { part: 2 }, 'end'])
    expect(expired).not.toHaveBeenCalled()
    expect(attempts[0]?.status).toBe(200)
    expect(attempts[0]?.url.href).toBe(url)
  })

  it('reports an expired stream after exactly three refused requests', async () => {
    const attempts: Attempt[] = []
    const url = streamUrl('private-expired', `${Date.now()}-0`, -1)
    const expired = vi.fn()
    const ended = vi.fn()
    const received = vi.fn<(data: unknown) => void>()
    client('eventsource', { retryMs: streamRetryMs }, attempts).stream(url, { maxFailures: 3 })
      .on('expired', expired)
      .on('end', ended)
      .on('entry', received)
    await vi.waitFor(() => expect(expired).toHaveBeenCalledExactlyOnceWith(), waitOptions)
    await expectNoRetry(attempts, 3, streamRetryMs * 6)

    expect(attempts.map(attempt => [attempt.url.href, attempt.status])).toEqual([[url, 401], [url, 401], [url, 401]])
    expect(ended).not.toHaveBeenCalled()
    expect(received).not.toHaveBeenCalled()
  })
})

describe('automatic transport negotiation', () => {
  it.each(['absent', 'null', 'public'] as const)('negotiates with %s Origin', async origin => {
    const attempts: Attempt[] = []
    const m = client('auto', {}, attempts, undefined, origin === 'public' ? murmur.address : origin === 'null' ? 'null' : undefined)
    const received = vi.fn()
    const topic = `auto-${origin}`
    m.channel(topic).listen('.update', received)
    await vi.waitFor(() => expect(attempts.map(({ method, status }) => [method, status])).toEqual(
      origin === 'null' ? [['POST', 403], ['GET', 200]] : [['POST', 200]],
    ), waitOptions)
    await vi.waitFor(() => expect(m.stats().connected).toBe(true), waitOptions)
    await publish(murmur.address, topic, 'update', 'ready')
    await vi.waitFor(() => expect(received).toHaveBeenCalledExactlyOnceWith('ready'), waitOptions)
  })
})

it('reconnects a live join as fresh when the attach-position heartbeat is lost', async () => {
  const requests: RequestInit[] = []
  let holdFrames = false
  let interrupt = () => {}
  const changed = vi.fn()
  const m = client('fetch', {
    retryMs: 20,
    streamFetch: async (input, init) => {
      const url = new URL(String(input))
      if (url.pathname.endsWith('/subscriptions')) {
        const response = await fetch(input, init)
        changed(response.status)
        return response
      }

      requests.push(init ?? {})
      const controller = new AbortController()
      interrupt = () => controller.abort()
      const signal = init?.signal ? AbortSignal.any([init.signal, controller.signal]) : controller.signal
      const response = await fetch(input, { ...init, signal })
      if (requests.length !== 1) return response
      const body = response.body?.pipeThrough(new TransformStream({
        transform(chunk, output) {
          if (!holdFrames) output.enqueue(chunk)
        },
      }))
      return new Response(body, { status: response.status, headers: response.headers })
    },
  })
  const attached = vi.fn()
  const joined = vi.fn()
  const received = vi.fn()
  m.on('attached', attached)
  m.channel('interrupted-initial').listen('.updated', received)
  await vi.waitFor(() => expect(attached).toHaveBeenCalledOnce(), waitOptions)
  const initial = await publish(murmur.address, 'interrupted-initial', 'updated', 'initial')
  await vi.waitFor(() => expect(received).toHaveBeenCalledExactlyOnceWith('initial'), waitOptions)
  holdFrames = true
  await publish(murmur.address, 'interrupted-join', 'updated', 'before join')
  const added = vi.fn()
  m.channel('interrupted-join').listen('.updated', added).onAttached(joined)
  await vi.waitFor(() => expect(changed).toHaveBeenCalledExactlyOnceWith(200), waitOptions)
  expect(m.stats().lastEventId).toBe(initial)
  expect(joined).not.toHaveBeenCalled()
  interrupt()
  await vi.waitFor(() => expect(joined).toHaveBeenCalledOnce(), waitOptions)
  expect(requests).toHaveLength(2)
  expect(JSON.parse(String(requests[1]?.body)).fresh).toEqual(['interrupted-join'])
  await publish(murmur.address, 'interrupted-join', 'updated', 'after reconnect')
  await vi.waitFor(() => expect(added).toHaveBeenCalledExactlyOnceWith('after reconnect'), waitOptions)
})

it('keeps server coverage for an existing private topic during tokenless changes', async () => {
  const changes: unknown[] = []
  const status: number[] = []
  const m = client('fetch', {
    authorizer: async topics => tokenFor(topics, 60),
    streamFetch: async (input, init) => {
      const isChange = new URL(String(input)).pathname.endsWith('/subscriptions')
      if (isChange) changes.push(JSON.parse(String(init?.body)))
      const response = await fetch(input, init)
      if (isChange) status.push(response.status)
      return response
    },
  })
  const attached = vi.fn()
  const delivered = vi.fn()
  m.on('attached', attached)
  m.private('retained-grant').listen('.updated', delivered)
  await vi.waitFor(() => expect(attached).toHaveBeenCalledOnce(), waitOptions)
  const joined = vi.fn()
  m.channel('public-change').onAttached(joined)
  await vi.waitFor(() => expect(joined).toHaveBeenCalledOnce(), waitOptions)
  m.leave('public-change')
  await vi.waitFor(() => expect(status).toEqual([200, 200]), waitOptions)
  expect(changes).toEqual([
    { rev: 1, topics: ['private-retained-grant', 'public-change'], tokens: [] },
    { rev: 2, topics: ['private-retained-grant'], tokens: [] },
  ])
  await publish(murmur.address, 'private-retained-grant', 'updated', 'covered')
  await vi.waitFor(() => expect(delivered).toHaveBeenCalledExactlyOnceWith('covered'), waitOptions)
  expect(m.stats().connections).toBe(1)
})

it('reconnects a silent real-server stream and replays from its cursor', async () => {
  const streamFetch = vi.fn<typeof fetch>((input, init) => fetch(input, init))
  const m = new Murmur({
    url: murmur.address + '/sse',
    transport: 'fetch',
    streamFetch,
    heartbeatTimeoutMs: 500,
    retryMs: 10,
    retryJitter: 0,
  })
  clients.push(m)
  const received = vi.fn()
  m.channel('watchdog').listen('.news', received)
  await vi.waitFor(() => expect(m.stats().connected).toBe(true), waitOptions)
  const id = await publish(murmur.address, 'watchdog', 'news', { value: 1 })
  await vi.waitFor(() => expect(m.stats().lastEventId).toBe(id), waitOptions)
  await vi.waitFor(() => expect(m.stats()).toMatchObject({ connections: 2, staleReconnects: 1 }), waitOptions)
  expect(new Headers(streamFetch.mock.calls[1]![1]?.headers).get('Last-Event-ID')).toBe(id)
  expect(received).toHaveBeenCalledOnce()
})

it('keeps both transports open on an unpublished server with a derived timeout', async () => {
  const quiet = await startMurmur(0.1)
  const subscriptions = (['eventsource', 'fetch'] as const).map(transport => {
    const client = new Murmur({
      url: quiet.address + '/sse', transport, EventSource, retryMs: 10, retryJitter: 0,
    })
    client.channel('quiet')
    return client
  })
  try {
    await vi.waitFor(() => {
      for (const client of subscriptions) expect(client.stats().connected).toBe(true)
    }, waitOptions)
    await new Promise(resolve => setTimeout(resolve, 5400))
    for (const client of subscriptions) {
      expect(client.stats()).toMatchObject({ connected: true, connections: 1, staleReconnects: 0 })
    }
  } finally {
    for (const client of subscriptions) client.close()
    await quiet.stop()
  }
}, 9000)

it.each(['eventsource', 'fetch'] as const)('resumes %s from the inherited heartbeat ID', async transport => {
  const chunks = [
    'event: murmur.connected\ndata: {"heartbeat":1}\n\nevent: murmur.attached\ndata: {}\n\nevent: murmur.heartbeat\ndata: {}\n\n',
    'id: 10-2\nevent: unobserved\ndata: {"topic":"news","data":{}}\n\nevent: murmur.heartbeat\ndata: {}\n\n',
  ]
  const streams: ReadableStreamDefaultController<Uint8Array>[] = []
  const streamFetch = vi.fn<typeof fetch>(async () => new Response(new ReadableStream({
    start(controller) {
      streams.push(controller)
      controller.enqueue(new TextEncoder().encode(chunks[0]))
    },
  }), { headers: { 'Content-Type': 'text/event-stream' } }))
  class InjectedEventSource extends EventSource {
    /** Routes the EventSource wire reader through the controlled response. */
    public constructor(url: string | URL, init?: EventSourceInit) {
      super(url, { ...init, fetch: streamFetch })
    }
  }
  const client = new Murmur({
    url: murmur.address + '/sse', transport, EventSource: InjectedEventSource, streamFetch, retryMs: 10, retryJitter: 0,
  })
  clients.push(client)
  const attached = vi.fn()
  client.on('attached', attached)
  client.channel('news')
  await vi.waitFor(() => expect(attached).toHaveBeenCalledOnce(), waitOptions)
  expect(client.stats().lastEventId).toBeUndefined()
  streams[0]!.enqueue(new TextEncoder().encode(chunks[1]))
  await vi.waitFor(() => expect(client.stats().lastEventId).toBe('10-2'), waitOptions)
  streams[0]!.error(new Error('stream dropped'))
  await vi.waitFor(() => expect(attached).toHaveBeenCalledTimes(2), waitOptions)
  const [url, init] = streamFetch.mock.calls[1]!
  const cursor = transport === 'fetch'
    ? new Headers(init?.headers).get('Last-Event-ID')
    : new URL(String(url)).searchParams.get('lastEventId')
  expect(cursor).toBe('10-2')
  expect(client.stats().lastEventId).toBe('10-2')
})

it('resumes a cursorless mixed POST subscription without replaying the fresh cutoff', async () => {
  const redis = await startMixedRedis()
  let server: Awaited<ReturnType<typeof startMurmur>> | undefined
  let subscription: Murmur | undefined
  try {
    server = await startMurmur(20, undefined, redis.url)
    const url = server.address + '/sse'
    const requests: Array<{ cursor: string | null; fresh?: string[] }> = []
    const abort = new AbortController()
    const streamFetch: typeof fetch = (input, init) => {
      const body = JSON.parse(String(init?.body))
      const cursor = new Headers(init?.headers).get('Last-Event-ID')
      const first = requests.length === 0
      if (first) body.fresh = ['new']
      requests.push({ cursor, fresh: body.fresh })
      const signal = first ? AbortSignal.any([init!.signal!, abort.signal]) : init?.signal
      return fetch(input, { ...init, signal, body: JSON.stringify(body) })
    }
    const old = vi.fn()
    const fresh = vi.fn()
    const markers: Array<string | undefined> = []
    const m = subscription = new Murmur({ url, transport: 'fetch', streamFetch, retryMs: 10, retryJitter: 0 })
    m.on('attached', () => {
      markers.push(m.stats().lastEventId)
      if (markers.length === 1) {
        redis.publishAfterMarker()
        abort.abort(new Error('Disconnect at the attachment marker'))
      }
    })
    m.channel('old').listen('.updated', old)
    m.channel('new').listen('.updated', fresh)
    await vi.waitFor(() => expect(requests).toEqual([{ cursor: null, fresh: ['new'] }]), waitOptions)

    await vi.waitFor(() => expect(redis.samples).toBe(1), waitOptions)
    const barrier = await fetch(url + '?topics=new&fresh=new', { signal: AbortSignal.timeout(2500) })
    const reader = barrier.body!.getReader()
    try {
      let wire = ''
      const decoder = new TextDecoder()
      while (!wire.includes('id: 10-3\nevent: murmur.attached')) {
        const { done, value } = await reader.read()
        if (done) throw new Error('Fresh-only subscription ended before attachment')
        wire += decoder.decode(value, { stream: true })
      }
      expect(markers).toEqual([])
    } finally {
      await reader.cancel()
    }

    redis.dispatch()
    await vi.waitFor(() => expect(markers).toEqual(['10-3', '10-4']), waitOptions)
    expect(requests).toEqual([{ cursor: null, fresh: ['new'] }, { cursor: '10-3', fresh: undefined }])
    expect(redis.requestedRanges).toEqual(['(10-3'])
    expect(old.mock.calls).toEqual([['ordinary']])
    expect(fresh.mock.calls).toEqual([['later']])
  } finally {
    subscription?.close()
    await server?.stop()
    await redis.stop()
  }
}, 10_000)

it('flushes an unnumbered heartbeat queued during replay after the attach marker', async () => {
  const held = await startMurmur(0.05, 0.25)
  try {
    const response = await fetch(held.address + '/sse?topics=news', { signal: AbortSignal.timeout(2000) })
    const reader = response.body!.getReader()
    try {
      const decoder = new TextDecoder()
      let wire = ''
      while (!wire.includes('event: murmur.heartbeat\ndata: {}\n\n')) {
        const chunk = await reader.read()
        if (chunk.done) throw new Error('Stream ended before a heartbeat')
        wire += decoder.decode(chunk.value, { stream: true })
      }
      expect(wire).toMatch(/id: \d+-\d+\nevent: murmur\.attached\ndata: \{\}\n\nevent: murmur\.heartbeat\ndata: \{\}\n\n/)
    } finally {
      await reader.cancel()
    }
  } finally {
    await held.stop()
  }
})

it.each(['eventsource', 'fetch'] as const)('tracks live presence across %s connections and reconnects', async transport => {
  const name = `members-${transport}`
  const opened = vi.fn()
  const a = client(transport, { authorizer: async topics => tokenFor(topics, 60, { id: 'a' }) })
  a.on('attached', opened)
  a.channel('presence-test-anchor')
  await vi.waitFor(() => expect(opened).toHaveBeenCalledOnce(), waitOptions)
  const hereA = vi.fn()
  const joining = vi.fn()
  const leaving = vi.fn()
  const channel = a.presence(name).here(hereA).joining(joining).leaving(leaving)
  await vi.waitFor(() => expect(hereA).toHaveBeenCalledWith([{ id: 'a' }]), waitOptions)
  expect(opened).toHaveBeenCalledOnce()
  joining.mockClear()

  const attempts: Attempt[] = []
  const b = client(transport, { retryMs: 10, authorizer: async topics => tokenFor(topics, 60, { id: 'b' }) }, attempts)
  const hereB = vi.fn()
  const attachedB = vi.fn()
  b.on('attached', attachedB)
  const received = vi.fn()
  b.presence(name).here(hereB).listen('.updated', received)
  await vi.waitFor(() => {
    expect(hereB).toHaveBeenCalledWith([{ id: 'a' }, { id: 'b' }])
    expect(joining).toHaveBeenCalledExactlyOnceWith({ id: 'b' })
  }, waitOptions)

  const duplicate = client(transport, { authorizer: async topics => tokenFor(topics, 60, { id: 'b' }) })
  const duplicateHere = vi.fn()
  duplicate.presence(name).here(duplicateHere)
  await vi.waitFor(() => expect(duplicateHere).toHaveBeenCalledOnce(), waitOptions)
  expect(joining).toHaveBeenCalledTimes(1)
  duplicate.close()

  attempts[0]!.interrupt()
  await vi.waitFor(() => expect(attachedB).toHaveBeenCalledTimes(2), waitOptions)
  await publish(murmur.address, `presence-${name}`, 'updated', 'reconnected')
  await vi.waitFor(() => expect(received).toHaveBeenCalledWith('reconnected'), waitOptions)
  expect(hereB).toHaveBeenCalledOnce()
  expect(channel.members()).toEqual([{ id: 'a' }, { id: 'b' }])
  expect(leaving).not.toHaveBeenCalled()
  expect(joining).toHaveBeenCalledTimes(1)
  b.close()
  await vi.waitFor(() => expect(leaving).toHaveBeenCalledExactlyOnceWith({ id: 'b' }), waitOptions)
  expect(channel.members()).toEqual([{ id: 'a' }])
})

it.each([
  ['eventsource', 'private'],
  ['fetch', 'private'],
  ['eventsource', 'presence'],
  ['fetch', 'presence'],
] as const)('delivers a %s whisper on a %s channel', async (transport, kind) => {
  const name = 'whisper-' + transport + '-' + kind
  const sender = client('fetch', { authorizer: async topics => tokenFor(topics, 60, { id: 'alice' }) })
  const receiver = client(transport, { authorizer: async topics => tokenFor(topics, 60, { id: 'bob' }) })
  const from = kind === 'private' ? sender.private(name) : sender.presence(name)
  const to = kind === 'private' ? receiver.private(name) : receiver.presence(name)
  const senderAttached = vi.fn()
  const receiverAttached = vi.fn()
  const delivered = vi.fn()
  const self = vi.fn()
  from.onAttached(senderAttached)
  to.onAttached(receiverAttached)
  from.listenForWhisper('typing', self)
  to.listenForWhisper('typing', delivered)
  await vi.waitFor(() => {
    expect(senderAttached).toHaveBeenCalledOnce()
    expect(receiverAttached).toHaveBeenCalledOnce()
  }, waitOptions)

  expect(await from.whisper('typing', { active: true })).toBe(true)
  await vi.waitFor(() => expect(delivered).toHaveBeenCalledExactlyOnceWith(
    { active: true }, kind === 'presence' ? { member: 'alice' } : {},
  ), waitOptions)
  expect(self).not.toHaveBeenCalled()
})

it('shares one real stream, relays presence and whispers, and replays after takeover', async () => {
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', { locks: new FakeLocks() })
  const topic = 'shared-news'
  const sharedOptions = {
    shareAcrossTabs: { key: 'integration' },
    lifecycle: false as const,
    authorizer: async (topics: string[]) => tokenFor(topics, 60, { id: 'shared-user' }),
  }
  const leader = client('fetch', sharedOptions)
  const follower = client('fetch', sharedOptions)
  const first = vi.fn()
  const second = vi.fn()
  const firstAttached = vi.fn()
  const secondAttached = vi.fn()
  leader.channel(topic).listen('.update', first).onAttached(firstAttached)
  follower.channel(topic).listen('.update', second).onAttached(secondAttached)
  await vi.waitFor(() => {
    expect(firstAttached).toHaveBeenCalledOnce()
    expect(secondAttached).toHaveBeenCalledOnce()
    expect(leader.stats().sharing).toBe('leader')
    expect(follower.stats().sharing).toBe('follower')
  }, waitOptions)
  const health = await fetch(murmur.address + '/health')
  expect(await health.json()).toEqual({ status: 'ok', connections: 1 })
  await publish(murmur.address, topic, 'update', 'both')
  await publish(murmur.address, topic, 'update', 'follower', leader.socketId())
  await vi.waitFor(() => expect(second.mock.calls).toEqual([['both'], ['follower']]), waitOptions)
  expect(first.mock.calls).toEqual([['both']])

  const here = vi.fn()
  const from = follower.presence('shared-room').here(here)
  await vi.waitFor(() => expect(here).toHaveBeenCalledExactlyOnceWith([{ id: 'shared-user' }]), waitOptions)
  const other = client('fetch', { authorizer: async topics => tokenFor(topics, 60, { id: 'other' }) })
  const whisper = vi.fn()
  const ready = vi.fn()
  other.presence('shared-room').listenForWhisper('typing', whisper).onAttached(ready)
  await vi.waitFor(() => expect(ready).toHaveBeenCalledOnce(), waitOptions)
  expect(await from.whisper('typing', { active: true })).toBe(true)
  await vi.waitFor(() => expect(whisper).toHaveBeenCalledExactlyOnceWith({ active: true }, { member: 'shared-user' }), waitOptions)

  leader.close()
  const replayed = await publish(murmur.address, topic, 'update', 'during takeover')
  await vi.waitFor(() => {
    expect(follower.stats()).toMatchObject({ sharing: 'leader', lastEventId: replayed })
    expect(second.mock.calls).toEqual([['both'], ['follower'], ['during takeover']])
  }, waitOptions)
  expect(here).toHaveBeenCalledOnce()
})

it('replays a broadcast to the sibling tab when the sender excludes itself during reconnect', async () => {
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', { locks: new FakeLocks() })
  const topic = 'shared-news'
  const attempts: Attempt[] = []
  let resumeReconnect!: () => void
  const reconnect = new Promise<void>(resolve => { resumeReconnect = resolve })
  const sharedOptions = {
    retryMs: 20,
    retryJitter: 0,
    shareAcrossTabs: { key: 'integration-reconnect' },
    lifecycle: false as const,
  }
  const leader = client('fetch', sharedOptions, attempts, () => reconnect)
  const follower = client('fetch', sharedOptions)
  const first = vi.fn()
  const second = vi.fn()
  const firstAttached = vi.fn()
  const secondAttached = vi.fn()
  leader.channel(topic).listen('.update', first).onAttached(firstAttached)
  follower.channel(topic).listen('.update', second).onAttached(secondAttached)
  await vi.waitFor(() => {
    expect(firstAttached).toHaveBeenCalledOnce()
    expect(secondAttached).toHaveBeenCalledOnce()
    expect(leader.stats().sharing).toBe('leader')
    expect(follower.stats().sharing).toBe('follower')
  }, waitOptions)
  const health = await fetch(murmur.address + '/health')
  expect(await health.json()).toEqual({ status: 'ok', connections: 1 })
  await publish(murmur.address, topic, 'update', 'both')
  await publish(murmur.address, topic, 'update', 'follower', leader.socketId())
  await vi.waitFor(() => expect(second.mock.calls).toEqual([['both'], ['follower']]), waitOptions)
  expect(first.mock.calls).toEqual([['both']])

  attempts[0]!.interrupt()
  try {
    await vi.waitFor(() => {
      expect(leader.stats().connected).toBe(false)
      expect(follower.stats().connected).toBe(false)
    }, waitOptions)
    await publish(murmur.address, topic, 'update', 'during reconnect', leader.socketId())
  } finally {
    resumeReconnect()
  }
  await vi.waitFor(() => expect(second.mock.calls).toEqual([['both'], ['follower'], ['during reconnect']]), waitOptions)
  expect(first.mock.calls).toEqual([['both']])
})
