import { afterEach, expect, it, vi } from 'vitest'
import { Murmur } from '../src/client.js'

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
  const client = new Murmur({ url: 'https://example.test/sse', streamFetch, authorizer, retryMs: 1, retryJitter: 0 })
  try {
    client.private('news')
    await vi.waitFor(() => expect(opened).toHaveBeenCalledOnce())
    client.channel('other')
    await vi.waitFor(() => expect(opened).toHaveBeenCalledTimes(2))
    expect(streamFetch).toHaveBeenCalledOnce()
    expect(authorizer).toHaveBeenCalledOnce()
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
      await vi.waitFor(() => expect(opened).toHaveBeenCalledTimes(2))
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
