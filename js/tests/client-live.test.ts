import { expect, it, vi } from 'vitest'
import { Murmur, type MurmurOptions } from '../src/client.js'

/** Opens a controllable SSE stream and records every change request. */
function harness(answer: (body: { rev: number; topics: string[]; tokens: string[] }) => Response | Promise<Response>,
  options: Partial<MurmurOptions> = {}, control = 'credential', attached = true) {
  const streams: ReadableStreamDefaultController<Uint8Array>[] = []
  const encoder = new TextEncoder()
  const change = vi.fn(answer)
  /** Emits an SSE frame on the current stream. */
  const frame = (event: string, data: unknown, id?: string) => {
    streams.at(-1)?.enqueue(encoder.encode(
      `${id ? `id: ${id}\n` : ''}event: ${event}\ndata: ${JSON.stringify(data)}\n\n`,
    ))
  }
  const opens = vi.fn()
  const streamFetch: typeof fetch = async (input, init) => {
    const body = JSON.parse(String(init?.body))
    if (String(input).endsWith('/subscriptions')) return change(body)
    opens(body)
    return new Response(new ReadableStream({
      start(controller) {
        streams.push(controller)
        frame('murmur.connected', { connection_id: 'a'.repeat(32), protocol: 1, control })
        if (attached) frame('murmur.attached', {}, '1-0')
      },
    }), { headers: { 'Content-Type': 'text/event-stream' } })
  }
  const client = new Murmur({ url: 'https://example.test/sse', streamFetch, retryMs: 1, ...options })
  const ready = vi.fn()
  client.on(attached ? 'attached' : 'connected', ready)
  client.channel('news')
  return { client, change, opens, ready, frame, streams }
}

/** Builds an applied change reply. */
function applied(topics: string[], position: string | null = null, denied: string[] = [], expires_at: number | null = null) {
  return Response.json({ topics, position, denied, expires_at })
}

it.each(['10-0', null])('confirms a live join at position %s', async position => {
  const h = harness(({ topics }) => applied(topics, position))
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    const subscribed = vi.fn()
    h.client.channel('other').onAttached(subscribed)
    await vi.waitFor(() => expect(h.change).toHaveBeenCalledOnce())
    if (position !== null) {
      h.frame('murmur.heartbeat', {}, '9-99')
      await vi.waitFor(() => expect(h.client.stats().lastEventId).toBe('9-99'))
      expect(subscribed).not.toHaveBeenCalled()
      h.frame('murmur.heartbeat', {}, position)
    }
    await vi.waitFor(() => expect(subscribed).toHaveBeenCalledOnce())
    expect(h.opens).toHaveBeenCalledOnce()
  } finally {
    h.client.close()
  }
})

it('coalesces both batches and sends nothing after leaving the final channel', async () => {
  let resolveChange!: (response: Response) => void
  const pending = new Promise<Response>(resolve => { resolveChange = resolve })
  const h = harness(({ topics }) => applied(topics))
  h.change.mockReturnValueOnce(pending)
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    for (const topic of ['one', 'two', 'three']) h.client.channel(topic)
    h.client.leave('two')
    await vi.waitFor(() => expect(h.change).toHaveBeenCalledOnce())
    h.client.channel('four')
    h.client.leave('three')
    expect(h.change).toHaveBeenCalledExactlyOnceWith({ rev: 1, topics: ['news', 'one', 'three'], tokens: [] })
    resolveChange(applied(['news', 'one', 'three']))
    await vi.waitFor(() => expect(h.change).toHaveBeenCalledTimes(2))
    expect(h.change).toHaveBeenLastCalledWith({ rev: 2, topics: ['news', 'one', 'four'], tokens: [] })
    for (const topic of ['news', 'one', 'four']) h.client.leave(topic)
    expect(h.client.stats().connected).toBe(false)
    expect(h.change).toHaveBeenCalledTimes(2)
    expect(h.opens).toHaveBeenCalledOnce()
  } finally {
    h.client.close()
  }
})

it.each([404, 413, 503, 200])('reconnects with an unconfirmed join marked fresh after HTTP %s', async status => {
  const h = harness(({ topics }) => status === 200 ? applied(topics, '2-0') : new Response(null, { status }))
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    h.client.channel('other')
    await vi.waitFor(() => expect(h.change).toHaveBeenCalledOnce())
    if (status === 200) h.streams[0]?.close()
    await vi.waitFor(() => expect(h.opens).toHaveBeenCalledTimes(2))
    expect(h.opens).toHaveBeenLastCalledWith(expect.objectContaining({ fresh: ['other'] }))
    expect(h.client.stats().subscriptionFallbacks).toBe(status === 200 ? 0 : 1)
  } finally {
    h.client.close()
  }
})

it.each([[false, 'key'], [true, '']] as const)('reopens when attachment=%s and credential=%j', async (attached, key) => {
  const h = harness(({ topics }) => applied(topics), {}, key, attached)
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    h.client.channel('other')
    await vi.waitFor(() => expect(h.opens).toHaveBeenCalledTimes(2))
    expect(h.change).not.toHaveBeenCalled()
  } finally {
    h.client.close()
  }
})

it('reauthorizes once after 422 before falling back', async () => {
  let grants = 0
  const h = harness(() => new Response(null, { status: 422 }), {
    authorizer: async () => ({ token: String(++grants), expires_at: Date.now() / 1000 + 3600 }),
  })
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    h.client.private('orders')
    await vi.waitFor(() => expect(h.opens).toHaveBeenCalledTimes(2))
    expect(h.change.mock.calls.map(([body]) => body.tokens)).toEqual([['1'], ['2']])
    expect(h.client.stats().subscriptionFallbacks).toBe(1)
  } finally {
    h.client.close()
  }
})

it('reports denied private topics and disables changes after origin refusal', async () => {
  const h = harness(() => applied(['news'], null, ['private-orders']), {
    authorizer: async () => ({ token: 'grant', expires_at: Date.now() / 1000 + 3600 }),
  })
  const denied = vi.fn()
  h.client.on('unauthorized', denied)
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    h.client.private('orders')
    await vi.waitFor(() => expect(denied).toHaveBeenCalledExactlyOnceWith(403, 'orders'))
    h.change.mockResolvedValueOnce(Response.json({ error: 'origin_not_allowed' }, { status: 403 }))
    h.client.channel('other')
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledTimes(2))
    h.client.channel('more')
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledTimes(3))
    expect(h.change).toHaveBeenCalledTimes(2)
  } finally {
    h.client.close()
  }
})

it('waits for Retry-After and advances past a stale revision', async () => {
  const h = harness(({ topics }) => applied(topics))
  h.change
    .mockReturnValueOnce(Response.json({ error: 'stale_revision', rev: 10 }, { status: 409 }))
    .mockReturnValueOnce(new Response(null, { status: 429, headers: { 'Retry-After': '2' } }))
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    vi.useFakeTimers()
    h.client.channel('other')
    await vi.advanceTimersByTimeAsync(0)
    expect(h.change.mock.calls.map(([body]) => body.rev)).toEqual([1, 11])
    h.client.channel('more')
    await vi.advanceTimersByTimeAsync(1999)
    expect(h.change).toHaveBeenCalledTimes(2)
    await vi.advanceTimersByTimeAsync(1)
    expect(h.change).toHaveBeenLastCalledWith({ rev: 12, topics: ['news', 'other', 'more'], tokens: [] })
    expect(h.opens).toHaveBeenCalledOnce()
  } finally {
    h.client.close()
    vi.useRealTimers()
  }
})

it('renews using the server expiry and the configured margin', async () => {
  const now = Math.floor(Date.now() / 1000)
  const authorizer = vi.fn()
    .mockResolvedValueOnce({ token: 'first', expires_at: now + 3600 })
    .mockResolvedValueOnce({ token: 'next', expires_at: now + 7200 })
  const h = harness(({ topics }) => applied(topics, null, [], now + 60), { authorizer, tokenRefreshMarginSeconds: 10 })
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    vi.useFakeTimers()
    vi.setSystemTime(now * 1000)
    h.client.private('orders')
    await vi.advanceTimersByTimeAsync(49_999)
    expect(authorizer).toHaveBeenCalledOnce()
    await vi.advanceTimersByTimeAsync(1)
    expect(authorizer).toHaveBeenCalledTimes(2)
    expect(h.change).toHaveBeenLastCalledWith({ rev: 2, topics: ['news', 'private-orders'], tokens: ['next'] })
    expect(h.opens).toHaveBeenCalledOnce()
  } finally {
    h.client.close()
    vi.useRealTimers()
  }
})

it.each([0, -1, Infinity, NaN])('rejects an invalid subscription timeout of %s', subscriptionTimeoutMs => {
  expect(() => new Murmur({ url: 'https://example.test/sse', subscriptionTimeoutMs })).toThrow(RangeError)
})

it('uses the attached stream for a join made by an attachment callback', async () => {
  const h = harness(({ topics }) => applied(topics))
  try {
    h.client.channel('news').onAttached(() => h.client.channel('other'))
    await vi.waitFor(() => expect(h.change).toHaveBeenCalledExactlyOnceWith({
      rev: 1, topics: ['news', 'other'], tokens: [],
    }))
    expect(h.opens).toHaveBeenCalledOnce()
  } finally {
    h.client.close()
  }
})
