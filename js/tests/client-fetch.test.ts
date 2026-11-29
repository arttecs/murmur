import { afterEach, expect, it, vi } from 'vitest'
import { Murmur } from '../src/client.js'

/** Allows a test to start with the transport selected by an earlier fallback. */
class EventSourceFirst extends Murmur {
  /** Selects EventSource without pinning it. */
  public startOnEventSource(): void {
    this.nextTransport = 'eventsource'
  }
}

afterEach(() => vi.unstubAllGlobals())

it('uses POST in auto mode and sends large private tokens in the body', async () => {
  const token = 't'.repeat(7000)
  const streamFetch = vi.fn<typeof fetch>(async () => new Response(new ReadableStream(), {
    headers: { 'Content-Type': 'text/event-stream' },
  }))
  const client = new Murmur({
    url: 'https://example.test/sse?topics=old&token=old',
    streamFetch,
    authorizer: async () => ({ token, expires_at: Date.now() / 1000 + 1000 }),
  })
  try {
    client.private('news')
    await vi.waitFor(() => expect(streamFetch).toHaveBeenCalledOnce())
    const [url, init] = streamFetch.mock.calls[0] ?? []
    expect(url).toBe('https://example.test/sse')
    expect(init?.method).toBe('POST')
    expect(JSON.parse(String(init?.body))).toMatchObject({ topics: ['private-news'], tokens: [token] })
  } finally {
    client.close()
  }
})

it.each([404, 405, 403])('stays on EventSource after legacy or origin response %s', async status => {
  const opened = vi.fn()
  vi.stubGlobal('EventSource', class extends EventTarget {
    /** Records a new fallback connection. */
    constructor() {
      super()
      opened()
    }
    /** Closes the fallback connection. */
    close() {}
  })
  const streamFetch = vi.fn(async () => new Response('{"error":"origin_not_allowed"}', { status }))
  const authorizer = vi.fn(async () => ({ token: 'secret', expires_at: Date.now() / 1000 + 1000 }))
  const client = new Murmur({ url: 'https://example.test/sse', streamFetch, authorizer, retryMs: 30_000, retryJitter: 0 })
  const disconnected = vi.fn()
  client.on('disconnected', disconnected)
  try {
    client.private('news')
    await vi.waitFor(() => expect(opened).toHaveBeenCalledOnce())
    client.channel('other')
    await vi.waitFor(() => expect(opened).toHaveBeenCalledTimes(2))
    expect(streamFetch).toHaveBeenCalledOnce()
    expect(authorizer).toHaveBeenCalledOnce()
    expect(disconnected).not.toHaveBeenCalled()
  } finally {
    client.close()
  }
})

it.each([undefined, ['post']] as const)('uses the fallback announcement %j to select the next transport', async capabilities => {
  const opened = vi.fn()
  const streamFetch = vi.fn<typeof fetch>()
    .mockRejectedValueOnce(new TypeError('preflight failed'))
    .mockResolvedValueOnce(new Response(new ReadableStream(), { headers: { 'Content-Type': 'text/event-stream' } }))
  vi.stubGlobal('EventSource', class extends EventTarget {
    /** Announces the server's capabilities after listeners are registered. */
    constructor() {
      super()
      opened()
      queueMicrotask(() => {
        if (opened.mock.calls.length === 2 && !capabilities) {
          this.dispatchEvent(new Event('error'))
          return
        }
        this.dispatchEvent(new Event('open'))
        this.dispatchEvent(new MessageEvent('murmur.connected', {
          data: JSON.stringify({ connection_id: 'a'.repeat(32), protocol: 1, capabilities }),
        }))
      })
    }
    /** Closes the fallback connection. */
    close() {}
  })
  const client = new Murmur({ url: 'https://example.test/sse', streamFetch, retryMs: 1, retryJitter: 0 })
  try {
    client.channel('news')
    await vi.waitFor(() => expect(opened).toHaveBeenCalledOnce())
    client.channel('other')
    if (capabilities) {
      await vi.waitFor(() => expect(streamFetch).toHaveBeenCalledTimes(2))
    } else {
      await vi.waitFor(() => expect(opened).toHaveBeenCalledTimes(3))
      expect(streamFetch).toHaveBeenCalledOnce()
    }
  } finally {
    client.close()
  }
})

it('alternates back to fetch when the fallback also fails before opening', async () => {
  const streamFetch = vi.fn<typeof fetch>()
    .mockRejectedValueOnce(new TypeError('offline'))
    .mockResolvedValueOnce(new Response(new ReadableStream(), { headers: { 'Content-Type': 'text/event-stream' } }))
  vi.stubGlobal('EventSource', class extends EventTarget {
    /** Fails the EventSource attempt after listeners are registered. */
    constructor() {
      super()
      queueMicrotask(() => this.dispatchEvent(new Event('error')))
    }
    /** Closes the fallback connection. */
    close() {}
  })
  const client = new Murmur({ url: 'https://example.test/sse', streamFetch, retryMs: 1, retryJitter: 0 })
  try {
    client.channel('news')
    await vi.waitFor(() => expect(streamFetch).toHaveBeenCalledTimes(2))
  } finally {
    client.close()
  }
})

it.each(['auto', 'eventsource', 'fetch'] as const)('respects %s with an injected EventSource', async transport => {
  const streamFetch = vi.fn<typeof fetch>(async () => new Response(new ReadableStream(), {
    headers: { 'Content-Type': 'text/event-stream' },
  }))
  const opened = vi.fn()
  class InjectedSource extends EventTarget {
    /** Records an EventSource connection. */
    constructor() {
      super()
      opened()
    }
    /** Closes the source. */
    close() {}
  }
  const client = new Murmur({
    url: 'https://example.test/sse', streamFetch, EventSource: InjectedSource as unknown as typeof EventSource, transport,
  })
  try {
    client.channel('news')
    await vi.waitFor(() => expect(transport === 'fetch' ? streamFetch : opened).toHaveBeenCalledOnce())
    expect(transport === 'fetch' ? opened : streamFetch).not.toHaveBeenCalled()
  } finally {
    client.close()
  }
})

it('retries fetch when the fallback URL exceeds the budget', async () => {
  const fallback = vi.fn()
  vi.stubGlobal('EventSource', fallback)
  const streamFetch = vi.fn<typeof fetch>().mockRejectedValueOnce(new TypeError('offline'))
    .mockImplementation(async () => new Response(new ReadableStream(), { headers: { 'Content-Type': 'text/event-stream' } }))
  const client = new Murmur({
    url: 'https://example.test/sse', streamFetch, retryMs: 1,
    authorizer: async () => ({ token: 'x'.repeat(7000), expires_at: Date.now() / 1000 + 1000 }),
  })
  try {
    client.private('news')
    await vi.waitFor(() => expect(streamFetch).toHaveBeenCalledTimes(2))
    expect(fallback).not.toHaveBeenCalled()
  } finally {
    client.close()
  }
})

it.each([400, 413])('stops on HTTP %s until subscriptions change', async status => {
  const streamFetch = vi.fn(async () => new Response(null, { status }))
  const client = new Murmur({ url: 'https://example.test/sse', streamFetch, retryMs: 1 })
  const error = vi.fn()
  const preparation = vi.fn()
  client.on('error', error)
  client.onConnectionPreparation(preparation)
  try {
    client.channel('news')
    await vi.waitFor(() => expect(error).toHaveBeenCalledOnce())
    expect(error.mock.calls[0]?.[0]?.message).toContain(String(status))
    expect(streamFetch).toHaveBeenCalledOnce()
    expect(preparation.mock.calls).toEqual([['connecting'], ['failed']])
    client.channel('more')
    await vi.waitFor(() => expect(error).toHaveBeenCalledTimes(2))
    expect(streamFetch).toHaveBeenCalledTimes(2)
  } finally {
    client.close()
  }
})

it('rejects an unknown transport', () => {
  expect(() => new Murmur({ url: 'https://example.test/sse', transport: 'unknown' as 'auto' })).toThrow(RangeError)
})

it('reports an unavailable explicit EventSource once', async () => {
  vi.stubGlobal('EventSource', undefined)
  const client = new Murmur({ url: 'https://example.test/sse', transport: 'eventsource', retryMs: 1 })
  const error = vi.fn()
  const disconnected = vi.fn()
  client.on('error', error)
  client.on('disconnected', disconnected)
  try {
    client.channel('news')
    await vi.waitFor(() => expect(error).toHaveBeenCalledOnce())
    expect(disconnected).not.toHaveBeenCalled()
  } finally {
    client.close()
  }
})

it('keeps fetch when EventSource is unavailable', async () => {
  vi.stubGlobal('EventSource', undefined)
  const streamFetch = vi.fn(async () => new Response(null, { status: 404 }))
  const client = new Murmur({ url: 'https://example.test/sse', streamFetch, retryMs: 1 })
  try {
    client.channel('news')
    await vi.waitFor(() => expect(streamFetch.mock.calls.length).toBeGreaterThan(1))
  } finally {
    client.close()
  }
})

it('falls back when constructing the fetch source throws', async () => {
  const fetch = Object.assign(() => Promise.resolve(new Response()), {
    bind() { throw new TypeError('cannot open fetch source') },
  })
  vi.stubGlobal('fetch', fetch)
  const fallback = vi.fn(function () { return Object.assign(new EventTarget(), { close() {} }) })
  vi.stubGlobal('EventSource', fallback)
  const client = new Murmur({ url: 'https://example.test/sse' })
  try {
    client.channel('news')
    await vi.waitFor(() => expect(fallback).toHaveBeenCalledOnce())
  } finally {
    client.close()
  }
})

it('imports without EventTarget', async () => {
  vi.resetModules()
  vi.stubGlobal('EventTarget', undefined)
  await expect(import('../src/client.js')).resolves.toHaveProperty('Murmur')
})

it('pins EventSource when fetch fails after promotion', async () => {
  const opened = vi.fn()
  vi.stubGlobal('EventSource', class extends EventTarget {
    /** Announces POST support after opening. */
    constructor() {
      super()
      opened()
      queueMicrotask(() => {
        this.dispatchEvent(new Event('open'))
        this.dispatchEvent(new MessageEvent('murmur.connected', {
          data: JSON.stringify({ connection_id: 'a'.repeat(32), protocol: 1, capabilities: ['post'] }),
        }))
      })
    }
    /** Closes the connection. */
    close() {}
  })
  const streamFetch = vi.fn<typeof fetch>().mockRejectedValue(new TypeError('POST blocked'))
  const client = new Murmur({ url: 'https://example.test/sse', streamFetch, retryMs: 1 })
  try {
    for (const [index, topic] of ['news', 'other', 'more'].entries()) {
      client.channel(topic)
      await vi.waitFor(() => expect(opened).toHaveBeenCalledTimes(index + 1))
    }
    expect(streamFetch).toHaveBeenCalledTimes(2)
  } finally {
    client.close()
  }
})

it('refreshes rejected private credentials and keeps fetch after a token 403', async () => {
  const fallback = vi.fn()
  vi.stubGlobal('EventSource', fallback)
  const streamFetch = vi.fn<typeof fetch>().mockResolvedValueOnce(new Response('{"error":"invalid_token"}', { status: 403 }))
    .mockImplementation(async () => new Response(new ReadableStream(), { headers: { 'Content-Type': 'text/event-stream' } }))
  const authorizer = vi.fn()
    .mockResolvedValueOnce({ token: 'first', expires_at: Date.now() / 1000 + 1000 })
    .mockResolvedValueOnce({ token: 'refreshed', expires_at: Date.now() / 1000 + 1000 })
  const client = new Murmur({ url: 'https://example.test/sse', streamFetch, authorizer, retryMs: 1 })
  try {
    client.private('news')
    await vi.waitFor(() => expect(client.stats().connected).toBe(true))
    expect(authorizer).toHaveBeenCalledTimes(2)
    expect(streamFetch.mock.calls.map(([, init]) => JSON.parse(String(init?.body)).tokens)).toEqual([['first'], ['refreshed']])
    expect(fallback).not.toHaveBeenCalled()
  } finally {
    client.close()
  }
})

it('keeps fetch on a pre-open network error after fetch already opened', async () => {
  const fallback = vi.fn()
  vi.stubGlobal('EventSource', fallback)
  const headers = { 'Content-Type': 'text/event-stream' }
  const streamFetch = vi.fn<typeof fetch>()
    .mockResolvedValueOnce(new Response('', { headers }))
    .mockRejectedValueOnce(new TypeError('offline'))
    .mockImplementation(async () => new Response(new ReadableStream(), { headers }))
  const client = new Murmur({ url: 'https://example.test/sse', streamFetch, retryMs: 1 })
  try {
    client.channel('news')
    await vi.waitFor(() => expect(streamFetch).toHaveBeenCalledTimes(3))
    expect(fallback).not.toHaveBeenCalled()
  } finally {
    client.close()
  }
})

it('honors HTTP Retry-After on the next fetch attempt', async () => {
  const times: number[] = []
  const streamFetch = vi.fn<typeof fetch>(async () => {
    times.push(performance.now())
    if (times.length === 1) return new Response(null, { status: 503, headers: { 'Retry-After': '1' } })
    return new Response(new ReadableStream(), { headers: { 'Content-Type': 'text/event-stream' } })
  })
  const client = new Murmur({ url: 'https://example.test/sse', streamFetch, retryMs: 1, retryJitter: 0 })
  try {
    client.channel('news')
    await vi.waitFor(() => expect(times).toHaveLength(2), { timeout: 2000 })
    const [first = 0, second = 0] = times
    expect(second - first).toBeGreaterThanOrEqual(990)
  } finally {
    client.close()
  }
})

it.each([false, true])('passes the announced connection, fresh topics, and credentials (%s)', async withCredentials => {
  const connection = 'a'.repeat(32)
  const encoder = new TextEncoder()
  const streamFetch = vi.fn<typeof fetch>(async () => new Response(new ReadableStream({
    start(controller) {
      controller.enqueue(encoder.encode(
        `event: murmur.connected\ndata: {"connection_id":"${connection}","protocol":1}\n\nid: 5-0\nevent: murmur.attached\ndata: {}\n\n`,
      ))
    },
  }), { headers: { 'Content-Type': 'text/event-stream' } }))
  const client = new Murmur({ url: 'https://example.test/sse', streamFetch, withCredentials })
  try {
    client.channel('news')
    await vi.waitFor(() => expect(client.stats().lastEventId).toBe('5-0'))
    expect(new Headers(streamFetch.mock.calls[0]?.[1]?.headers).has('Last-Event-ID')).toBe(false)
    client.channel('other')
    await vi.waitFor(() => expect(streamFetch).toHaveBeenCalledTimes(2))
    const init = streamFetch.mock.calls[1]?.[1]
    expect(new Headers(init?.headers).get('Last-Event-ID')).toBe('5-0')
    expect(init?.credentials).toBe(withCredentials ? 'include' : 'same-origin')
    expect(JSON.parse(String(init?.body))).toEqual({ topics: ['news', 'other'], connection, fresh: ['other'] })
  } finally {
    client.close()
  }
})

it('uses pinned EventSource once the subscriptions fit after a legacy response', async () => {
  const fallback = vi.fn(function () { return Object.assign(new EventTarget(), { close() {} }) })
  vi.stubGlobal('EventSource', fallback)
  const streamFetch = vi.fn(async () => new Response(null, { status: 404 }))
  const client = new Murmur({
    url: 'https://example.test/sse', streamFetch, retryMs: 30_000,
    authorizer: async () => ({ token: 'x'.repeat(7000), expires_at: Date.now() / 1000 + 1000 }),
  })
  const error = vi.fn()
  client.on('error', error)
  try {
    client.channel('news')
    client.private('large')
    await vi.waitFor(() => expect(error).toHaveBeenCalledOnce())
    client.leave('large')
    await vi.waitFor(() => expect(fallback).toHaveBeenCalledOnce())
    expect(streamFetch).toHaveBeenCalledOnce()
  } finally {
    client.close()
  }
})

it('falls back when opening a replacement fetch source throws synchronously', async () => {
  const fallback = vi.fn(function () { return Object.assign(new EventTarget(), { close() {} }) })
  vi.stubGlobal('EventSource', fallback)
  const first = vi.fn<typeof fetch>(async () => new Response(new ReadableStream(), {
    headers: { 'Content-Type': 'text/event-stream' },
  }))
  vi.stubGlobal('fetch', first)
  const client = new Murmur({ url: 'https://example.test/sse', retryMs: 1 })
  try {
    client.channel('news')
    await vi.waitFor(() => expect(client.stats().connected).toBe(true))
    vi.stubGlobal('fetch', Object.assign(first, {
      bind() { throw new TypeError('cannot open fetch source') },
    }))
    client.channel('more')
    await vi.waitFor(() => expect(fallback).toHaveBeenCalledOnce())
  } finally {
    client.close()
  }
})

it('reports the URL budget immediately after a legacy response with oversized tokens', async () => {
  vi.useFakeTimers()
  vi.stubGlobal('EventSource', vi.fn())
  const streamFetch = vi.fn(async () => new Response(null, { status: 404 }))
  const client = new Murmur({
    url: 'https://example.test/sse', streamFetch, retryMs: 30_000,
    authorizer: async () => ({ token: 'x'.repeat(7000), expires_at: Date.now() / 1000 + 1000 }),
  })
  const error = vi.fn()
  const preparation = vi.fn()
  client.on('error', error)
  client.onConnectionPreparation(preparation)
  try {
    client.private('large')
    await vi.advanceTimersByTimeAsync(0)
    expect(error).toHaveBeenCalledOnce()
    expect(preparation).toHaveBeenLastCalledWith('failed')
    expect(streamFetch).toHaveBeenCalledOnce()
    await vi.advanceTimersByTimeAsync(60_000)
    expect(streamFetch).toHaveBeenCalledOnce()
  } finally {
    client.close()
    vi.useRealTimers()
  }
})

it.each(['fetch', 'eventsource'])('allows one immediate switch starting from %s', async first => {
  vi.useFakeTimers()
  const order: string[] = []
  const streamFetch = vi.fn<typeof fetch>().mockImplementation(async () => {
    order.push('fetch')
    throw new TypeError('offline')
  })
  const fallback = vi.fn(function () {
    order.push('eventsource')
    const source = Object.assign(new EventTarget(), { close() {} })
    if (fallback.mock.calls.length < 4) Promise.resolve().then(() => source.dispatchEvent(new Event('error')))
    return source
  })
  vi.stubGlobal('EventSource', fallback)
  const client = new EventSourceFirst({ url: 'https://example.test/sse', streamFetch, retryMs: 30_000, retryJitter: 0 })
  const disconnected = vi.fn()
  client.on('disconnected', disconnected)
  try {
    if (first === 'eventsource') client.startOnEventSource()
    client.channel('news')
    await vi.advanceTimersByTimeAsync(100)
    expect(streamFetch).toHaveBeenCalledOnce()
    expect(fallback).toHaveBeenCalledOnce()
    expect(disconnected).toHaveBeenCalledOnce()
    expect(order).toEqual(first === 'fetch' ? ['fetch', 'eventsource'] : ['eventsource', 'fetch'])
  } finally {
    client.close()
    vi.useRealTimers()
  }
})

it('clears promotion after fetch opens successfully', async () => {
  const fallback = vi.fn(function () {
    const source = Object.assign(new EventTarget(), { close() {} })
    queueMicrotask(() => {
      source.dispatchEvent(new Event('open'))
      source.dispatchEvent(new MessageEvent('murmur.connected', {
        data: JSON.stringify({ connection_id: 'a'.repeat(32), protocol: 1, capabilities: ['post'] }),
      }))
    })
    return source
  })
  vi.stubGlobal('EventSource', fallback)
  const headers = { 'Content-Type': 'text/event-stream' }
  const streamFetch = vi.fn<typeof fetch>()
    .mockRejectedValueOnce(new TypeError('initial failure'))
    .mockResolvedValueOnce(new Response(new ReadableStream(), { headers }))
    .mockRejectedValueOnce(new TypeError('later failure'))
    .mockResolvedValueOnce(new Response(new ReadableStream(), { headers }))
  const client = new Murmur({ url: 'https://example.test/sse', streamFetch, retryMs: 1 })
  try {
    client.channel('news')
    await vi.waitFor(() => expect(client.stats().connections).toBe(1))
    client.channel('other')
    await vi.waitFor(() => expect(client.stats().connections).toBe(2))
    client.channel('more')
    await vi.waitFor(() => expect(streamFetch).toHaveBeenCalledTimes(4))
    expect(fallback).toHaveBeenCalledOnce()
  } finally {
    client.close()
  }
})

it('backs off after a fetch opening error when the selected EventSource URL is too long', async () => {
  vi.useFakeTimers()
  vi.stubGlobal('EventSource', vi.fn())
  const streamFetch = vi.fn<typeof fetch>().mockRejectedValue(new TypeError('offline'))
  const client = new EventSourceFirst({
    url: 'https://example.test/sse', streamFetch, retryMs: 30_000, retryJitter: 0,
    authorizer: async () => ({ token: 'x'.repeat(7000), expires_at: Date.now() / 1000 + 3600 }),
  })
  try {
    client.startOnEventSource()
    client.private('news')
    await vi.advanceTimersByTimeAsync(100)
    expect(streamFetch).toHaveBeenCalledOnce()
  } finally {
    client.close()
    vi.useRealTimers()
  }
})

it('registers presence names through fallback and reconnect until the last presence channel leaves', async () => {
  const added = vi.fn()
  const removed = vi.fn()
  const sources: EventTarget[] = []
  class ObservedSource extends EventTarget {
    constructor() {
      super()
      sources.push(this)
    }
    override addEventListener(...args: Parameters<EventTarget['addEventListener']>): void {
      added(...args)
      super.addEventListener(...args)
    }
    override removeEventListener(...args: Parameters<EventTarget['removeEventListener']>): void {
      removed(...args)
      super.removeEventListener(...args)
    }
    close(): void {}
  }
  const m = new Murmur({
    url: 'https://example.test/sse', streamFetch: async () => new Response(null, { status: 405 }),
    EventSource: ObservedSource as unknown as typeof EventSource,
    authorizer: async () => ({ token: 'member', expires_at: Date.now() / 1000 + 60 }),
    retryMs: 1, retryJitter: 0,
  })
  const events = ['members', 'joined', 'left', 'failed'].map(name => `murmur.presence.${name}`)
  try {
    m.channel('public-room').listen('.murmur.presence.members', vi.fn())
    m.presence('room')
    await vi.waitFor(() => expect(sources).toHaveLength(1))
    for (const event of events) expect(added).toHaveBeenCalledWith(event, expect.any(Function))
    added.mockClear()
    sources[0]!.dispatchEvent(new Event('error'))
    await vi.waitFor(() => expect(sources).toHaveLength(2))
    for (const event of events) expect(added).toHaveBeenCalledWith(event, expect.any(Function))
    added.mockClear()
    removed.mockClear()
    m.leave('room')
    for (const event of events) expect(removed).toHaveBeenCalledWith(event, expect.any(Function))
    await vi.waitFor(() => expect(sources).toHaveLength(3))
    for (const event of events) expect(added).not.toHaveBeenCalledWith(event, expect.any(Function))
  } finally {
    m.close()
  }
})

it('counts member tokens against the EventSource request budget', async () => {
  const opened = vi.fn()
  const errors = vi.fn()
  const m = new Murmur({
    url: 'https://example.test/sse', transport: 'eventsource',
    EventSource: opened as unknown as typeof EventSource,
    authorizer: async () => ({ token: 'm'.repeat(9000), expires_at: Date.now() / 1000 + 60 }),
  })
  try {
    m.on('error', errors)
    m.presence('room')
    await vi.waitFor(() => expect(errors).toHaveBeenCalledWith(expect.objectContaining({
      message: expect.stringContaining('request budget'),
    })))
    expect(opened).not.toHaveBeenCalled()
    expect(m.stats().presenceChannels).toBe(1)
  } finally {
    m.close()
  }
})

it.each(['fetch', 'eventsource'] as const)('handles a pre-open %s rejection without inferring unsupported presence', async transport => {
  const opened = vi.fn()
  const unsupported = vi.fn()
  const requests = vi.fn(async () => ({ token: 'member', expires_at: Date.now() / 1000 + 60 }))
  class RejectedSource extends EventTarget {
    constructor() {
      super()
      opened()
      queueMicrotask(() => this.dispatchEvent(new Event('error')))
    }
    close(): void {}
  }
  const client = new Murmur({
    url: 'https://example.test/sse', transport, authorizer: requests,
    EventSource: RejectedSource as unknown as typeof EventSource,
    streamFetch: async () => { opened(); return new Response(null, { status: 403 }) },
    retryMs: 1, retryJitter: 0,
  })
  try {
    client.presence('room').presenceError(unsupported)
    await vi.waitFor(() => expect(opened.mock.calls.length).toBeGreaterThanOrEqual(3))
    expect(requests.mock.calls.length).toBeGreaterThanOrEqual(2)
    expect(unsupported).not.toHaveBeenCalled()
  } finally {
    client.close()
  }
})
