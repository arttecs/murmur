import { expect, it, vi } from 'vitest'
import { Murmur, type MurmurOptions } from '../src/client.js'

/** Opens a controllable SSE stream and records every change request. */
function harness(answer: (body: { rev: number; topics: string[]; tokens: string[] }) => Response | Promise<Response>,
  options: Partial<MurmurOptions> = {}, control = 'credential', attached = true, capabilities?: string[] | (() => string[] | undefined), beforeAnnouncement?: (emit: (event: string, data: unknown, id?: string) => void, attempt: number) => void) {
  const streams: ReadableStreamDefaultController<Uint8Array>[] = []
  const encoder = new TextEncoder()
  const change = vi.fn(answer)
  const changeSignals: (AbortSignal | null | undefined)[] = []
  /** Emits an SSE frame on the current stream. */
  const frame = (event: string, data: unknown, id?: string) => {
    streams.at(-1)?.enqueue(encoder.encode(
      `${id ? `id: ${id}\n` : ''}event: ${event}\ndata: ${JSON.stringify(data)}\n\n`,
    ))
  }
  const opens = vi.fn()
  const streamFetch: typeof fetch = async (input, init) => {
    const body = JSON.parse(String(init?.body))
    if (String(input).endsWith('/subscriptions')) {
      changeSignals.push(init?.signal)
      return change(body)
    }
    opens(body)
    return new Response(new ReadableStream({
      start(controller) {
        streams.push(controller)
        beforeAnnouncement?.(frame, streams.length)
        frame('murmur.connected', {
          connection_id: 'a'.repeat(32), protocol: 1, control,
          capabilities: typeof capabilities === 'function' ? capabilities() : capabilities,
        })
        if (attached) frame('murmur.attached', {}, '1-0')
      },
    }), { headers: { 'Content-Type': 'text/event-stream' } })
  }
  const client = new Murmur({ url: 'https://example.test/sse', streamFetch, retryMs: 1, ...options })
  const ready = vi.fn()
  client.on(attached ? 'attached' : 'connected', ready)
  client.channel('news')
  return { client, change, changeSignals, opens, ready, frame, streams }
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
      h.frame('murmur.heartbeat', {})
      const delivered = vi.fn()
      h.client.on('gap', delivered)
      h.frame('murmur.gap', {})
      await vi.waitFor(() => expect(delivered).toHaveBeenCalledOnce())
      expect(h.client.stats().lastEventId).toBe('9-99')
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
    await new Promise(resolve => setTimeout(resolve, 0))
    expect(h.change.mock.calls.map(([body]) => body)).toEqual([{ rev: 1, topics: ['news', 'one', 'three'], tokens: [] }])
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

it('bypasses interrupted authorization to apply a public join', async () => {
  const authorizer = vi.fn((_topics: string[], _signal?: AbortSignal) => new Promise<never>(() => {}))
  const h = harness(({ topics }) => applied(topics), { authorizer })
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    h.client.private('slow')
    await vi.waitFor(() => expect(authorizer).toHaveBeenCalledOnce())
    const attached = vi.fn()
    h.client.channel('other').onAttached(attached)
    await vi.waitFor(() => expect(attached).toHaveBeenCalledOnce())
    await vi.waitFor(() => expect(authorizer).toHaveBeenCalledTimes(2))
    expect(authorizer.mock.calls[0]?.[1]?.aborted).toBe(true)
    h.client.leave('slow')
    expect(authorizer.mock.calls[1]?.[1]?.aborted).toBe(true)
    await new Promise(resolve => setTimeout(resolve, 0))
    expect(h.change.mock.lastCall?.[0].topics).toEqual(['news', 'other'])
    expect(h.change.mock.calls.every(([body]) => !body.topics.includes('private-slow'))).toBe(true)
  } finally {
    h.client.close()
  }
})

it('reconnects after two stale answers', async () => {
  const timer = vi.fn()
  const h = harness(async () => {
    await new Promise(resolve => setTimeout(resolve, 0))
    return Response.json({ error: 'stale_revision', rev: 41 }, { status: 409 })
  })
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    h.client.channel('other')
    setTimeout(timer, 0)
    await vi.waitFor(() => expect(h.opens).toHaveBeenCalledTimes(2), { timeout: 300 })
    expect(timer).toHaveBeenCalledOnce()
    expect(h.change.mock.calls.map(([body]) => body.rev)).toEqual([1, 42])
    expect(h.client.stats().subscriptionFallbacks).toBe(1)
  } finally {
    h.client.close()
  }
})

it.each([false, true])('confirms a second name on an active topic (private first: %s)', async privateFirst => {
  const h = harness(({ topics }) => applied(topics), {
    authorizer: async () => ({ token: 'grant', expires_at: Date.now() / 1000 + 3600 }),
  })
  const join = (privateChannel: boolean) => privateChannel
    ? h.client.private('orders') : h.client.channel('private-orders')
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    const first = vi.fn()
    join(privateFirst).onAttached(first)
    await vi.waitFor(() => expect(first).toHaveBeenCalledOnce())
    const next = vi.fn()
    join(!privateFirst).onAttached(next)
    await vi.waitFor(() => expect(next).toHaveBeenCalledOnce(), { timeout: 300 })
    expect(first).toHaveBeenCalledOnce()
    expect(h.change).toHaveBeenCalledOnce()
  } finally {
    h.client.close()
  }
})

it.each(['network', 'timeout'])('disables live changes after two consecutive %s failures', async failure => {
  const h = harness(() => failure === 'network' ? Promise.reject(new TypeError('offline'))
    : new Promise<Response>(() => {}), { subscriptionTimeoutMs: 5 })
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    for (const [index, topic] of ['one', 'two', 'three'].entries()) {
      h.client.channel(topic)
      await vi.waitFor(() => expect(h.ready).toHaveBeenCalledTimes(index + 2), { timeout: 300 })
    }
    expect(h.change).toHaveBeenCalledTimes(2)
  } finally {
    h.client.close()
  }
})

it('sends only new grants and retries an unexpected denial once with all grants', async () => {
  const authorizer = vi.fn(async (topics: string[]) => topics.map(topic => ({
    token: topic, channels: [topic], expires_at: Date.now() / 1000 + (topic === 'private-one' ? 10 : 3600),
  })))
  const h = harness(({ topics }) => applied(topics), { authorizer })
  const denied = vi.fn()
  h.client.on('unauthorized', denied)
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    const first = vi.fn()
    h.client.private('one').onAttached(first)
    await vi.waitFor(() => expect(first).toHaveBeenCalledOnce())
    h.change.mockReturnValueOnce(applied(['news', 'private-two'], null, ['private-one']))
      .mockReturnValueOnce(applied(['news', 'private-two'], null, ['private-one']))
    h.client.private('two')
    await vi.waitFor(() => expect(denied).toHaveBeenCalledExactlyOnceWith(403, 'one'))
    expect(authorizer.mock.calls.map(([topics]) => topics)).toEqual([['private-one'], ['private-two']])
    expect(h.change.mock.calls.map(([body]) => body.tokens)).toEqual([
      ['private-one'], ['private-two'], ['private-one', 'private-two'],
    ])
  } finally {
    h.client.close()
  }
})

it('renews only the grant approaching expiry', async () => {
  const now = Math.floor(Date.now() / 1000)
  const authorizer = vi.fn(async (topics: string[]) => topics.map(topic => ({
    token: topic + ':' + Date.now(), channels: [topic], expires_at: now + (topic === 'private-one' ? 60 : 3600),
  })))
  const h = harness(({ topics }) => applied(topics, null, [], now + 60), { authorizer, tokenRefreshMarginSeconds: 10 })
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    vi.useFakeTimers()
    vi.setSystemTime(now * 1000)
    h.client.private('one')
    h.client.private('two')
    await vi.advanceTimersByTimeAsync(50_000)
    expect(authorizer.mock.calls.map(([topics]) => topics)).toEqual([['private-one', 'private-two'], ['private-one']])
    expect(h.change.mock.lastCall?.[0].tokens).toEqual(['private-one:' + (now + 50) * 1000])
  } finally {
    h.client.close()
    vi.useRealTimers()
  }
})

it('confirms immediately when the cursor is already past the attach position', async () => {
  const h = harness(({ topics }) => applied(topics, '2-0'))
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    h.frame('murmur.heartbeat', {}, '3-0')
    await vi.waitFor(() => expect(h.client.stats().lastEventId).toBe('3-0'))
    const joined = vi.fn()
    h.client.channel('other').onAttached(joined)
    await vi.waitFor(() => expect(joined).toHaveBeenCalledOnce(), { timeout: 300 })
  } finally {
    h.client.close()
  }
})

it('aborts a dropped stream’s change and preserves the stream retry delay', async () => {
  const h = harness(() => new Promise<Response>(() => {}), {
    retryMs: 1000, retryJitter: 0, subscriptionTimeoutMs: 50,
  })
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    vi.useFakeTimers()
    h.client.channel('other')
    await vi.advanceTimersByTimeAsync(0)
    expect(h.change).toHaveBeenCalledOnce()
    h.streams[0]?.close()
    await vi.advanceTimersByTimeAsync(999)
    expect(h.changeSignals[0]?.aborted).toBe(true)
    expect(h.opens).toHaveBeenCalledOnce()
    expect(h.client.stats().subscriptionFallbacks).toBe(0)
    await vi.advanceTimersByTimeAsync(1)
    expect(h.ready).toHaveBeenCalledTimes(2)
  } finally {
    h.client.close()
    vi.useRealTimers()
  }
})

it('aborts an outstanding change immediately when the client closes', async () => {
  const h = harness(() => new Promise<Response>(() => {}))
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    h.client.channel('other')
    await vi.waitFor(() => expect(h.change).toHaveBeenCalledOnce())
    h.client.close()
    expect(h.changeSignals[0]?.aborted).toBe(true)
  } finally {
    h.client.close()
  }
})

it('waits half of a short lease and stops renewing an unchanged deadline', async () => {
  const now = Math.floor(Date.now() / 1000)
  const authorizer = vi.fn(async () => ({ token: 'grant', expires_at: now + 60 }))
  const h = harness(({ topics }) => applied(topics, null, [], now + 4), {
    authorizer, tokenRefreshMarginSeconds: 10,
  })
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    vi.useFakeTimers()
    vi.setSystemTime(now * 1000)
    h.client.private('orders')
    await vi.advanceTimersByTimeAsync(1999)
    expect(h.change).toHaveBeenCalledOnce()
    await vi.advanceTimersByTimeAsync(1)
    expect(h.change).toHaveBeenCalledTimes(2)
    await vi.advanceTimersByTimeAsync(1500)
    expect(h.change).toHaveBeenCalledTimes(2)
  } finally {
    h.client.close()
    vi.useRealTimers()
  }
})

it('clears renewal when a stream drops', async () => {
  const now = Math.floor(Date.now() / 1000)
  const h = harness(({ topics }) => applied(topics, null, [], now + 4), {
    authorizer: async () => ({ token: 'grant', expires_at: now + 60 }),
    retryMs: 20_000, retryJitter: 0,
  })
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    vi.useFakeTimers()
    vi.setSystemTime(now * 1000)
    h.client.private('orders')
    await vi.advanceTimersByTimeAsync(0)
    expect(vi.getTimerCount()).toBe(1)
    h.streams[0]?.close()
    await vi.advanceTimersByTimeAsync(0)
    expect(vi.getTimerCount()).toBe(1)
    await vi.advanceTimersByTimeAsync(5000)
    expect(h.change).toHaveBeenCalledOnce()
    expect(h.opens).toHaveBeenCalledOnce()
  } finally {
    h.client.close()
    vi.useRealTimers()
  }
})

it('schedules renewal on initial attachment and keeps a still-valid grant when refresh returns none', async () => {
  const now = Math.floor(Date.now() / 1000)
  const authorizer = vi.fn()
    .mockResolvedValueOnce({ token: 'grant', expires_at: now + 10 })
    .mockResolvedValueOnce([])
  vi.useFakeTimers()
  vi.setSystemTime(now * 1000)
  const h = harness(({ topics }) => applied(topics, null, [], now + 10), { authorizer })
  try {
    h.client.private('orders')
    await vi.advanceTimersByTimeAsync(4999)
    expect(h.ready).toHaveBeenCalledOnce()
    expect(h.change).not.toHaveBeenCalled()
    await vi.advanceTimersByTimeAsync(1)
    expect(h.change).toHaveBeenCalledExactlyOnceWith({
      rev: 1, topics: ['news', 'private-orders'], tokens: ['grant'],
    })
  } finally {
    h.client.close()
    vi.useRealTimers()
  }
})

it('keeps an active private topic when a join interrupts reauthorization after 422', async () => {
  let hang = false
  const authorizer = vi.fn(async (topics: string[]) => {
    if (hang) return new Promise<never>(() => {})
    return topics.map(topic => ({ token: topic + '-t', channels: [topic], expires_at: Date.now() / 1000 + 3600 }))
  })
  const h = harness(({ topics }) => applied(topics), { authorizer })
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    const orders = vi.fn()
    h.client.private('orders').onAttached(orders)
    await vi.waitFor(() => expect(orders).toHaveBeenCalledOnce())
    h.change.mockImplementationOnce(() => {
      hang = true
      return new Response(null, { status: 422 })
    })
    h.client.private('two')
    await vi.waitFor(() => expect(authorizer).toHaveBeenCalledTimes(3))
    h.client.channel('other')
    await vi.waitFor(() => expect(h.change.mock.calls.at(-1)?.[0].topics).toContain('other'))
    expect(h.change.mock.calls.every(([body]) => body.topics.includes('private-orders'))).toBe(true)
  } finally {
    h.client.close()
  }
})

it('clamps the renewal timeout to the maximum supported delay', async () => {
  const now = Math.floor(Date.now() / 1000)
  const expiry = now + 3_000_000
  vi.useFakeTimers()
  vi.setSystemTime(now * 1000)
  const timer = vi.spyOn(globalThis, 'setTimeout')
  const h = harness(({ topics }) => applied(topics, null, [], expiry), {
    authorizer: async () => ({ token: 'grant', expires_at: expiry }),
  })
  try {
    h.client.private('orders')
    await vi.advanceTimersByTimeAsync(0)
    expect(h.ready).toHaveBeenCalledOnce()
    expect(timer).toHaveBeenCalledWith(expect.any(Function), 2 ** 31 - 1)
  } finally {
    h.client.close()
    timer.mockRestore()
    vi.useRealTimers()
  }
})

it('does not confirm a denied topic even if the reply also lists it as active', async () => {
  const h = harness(({ topics }) => applied(topics, null, ['private-orders']), {
    authorizer: async () => ({ token: 'grant', expires_at: Date.now() / 1000 + 60 }),
  })
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    const attached = vi.fn()
    const denied = vi.fn()
    h.client.private('orders').error(denied).onAttached(attached)
    await vi.waitFor(() => expect(denied).toHaveBeenCalledExactlyOnceWith(403))
    expect(attached).not.toHaveBeenCalled()
  } finally {
    h.client.close()
  }
})

it('keeps attempting live changes after repeated 404s and after a success between failures', async () => {
  const h = harness(({ topics }) => applied(topics))
  h.change.mockResolvedValueOnce(new Response(null, { status: 404 }))
    .mockResolvedValueOnce(new Response(null, { status: 404 }))
    .mockRejectedValueOnce(new TypeError('offline'))
    .mockImplementationOnce(({ topics }) => applied(topics))
    .mockRejectedValueOnce(new TypeError('offline'))
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    for (const [index, topic] of ['one', 'two', 'three'].entries()) {
      h.client.channel(topic)
      await vi.waitFor(() => expect(h.ready).toHaveBeenCalledTimes(index + 2))
    }
    const attached = vi.fn()
    h.client.channel('four').onAttached(attached)
    await vi.waitFor(() => expect(attached).toHaveBeenCalledOnce())
    h.client.channel('five')
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledTimes(5))
    const final = vi.fn()
    h.client.channel('six').onAttached(final)
    await vi.waitFor(() => expect(final).toHaveBeenCalledOnce())
    expect(h.change).toHaveBeenCalledTimes(6)
  } finally {
    h.client.close()
  }
})

it('applies a public join even when renewing a private grant is blocked', async () => {
  const now = Math.floor(Date.now() / 1000)
  const authorizer = vi.fn()
    .mockResolvedValueOnce({ token: 'grant', expires_at: now + 60 })
    .mockImplementation(() => new Promise<never>(() => {}))
  const h = harness(({ topics }) => applied(topics, null, [], now + 10), { authorizer })
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    vi.useFakeTimers()
    vi.setSystemTime(now * 1000)
    h.client.private('orders')
    await vi.advanceTimersByTimeAsync(5000)
    expect(authorizer).toHaveBeenCalledTimes(2)
    const attached = vi.fn()
    h.client.channel('other').onAttached(attached)
    await vi.advanceTimersByTimeAsync(0)
    expect(attached).toHaveBeenCalledOnce()
    expect(h.change).toHaveBeenLastCalledWith({ rev: 2, topics: ['news', 'private-orders', 'other'], tokens: [] })
  } finally {
    h.client.close()
    vi.useRealTimers()
  }
})

it('preserves the cursor barrier when an alias replaces an unconfirmed channel', async () => {
  const h = harness(({ topics }) => applied(topics, '2-0'), {
    authorizer: async () => ({ token: 'grant', expires_at: Date.now() / 1000 + 60 }),
  })
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    vi.useFakeTimers()
    h.client.channel('private-orders')
    await vi.advanceTimersByTimeAsync(0)
    expect(h.change).toHaveBeenCalledOnce()
    const attached = vi.fn()
    h.client.private('orders').onAttached(attached)
    h.client.leaveSubscription('private-orders', false)
    await vi.advanceTimersByTimeAsync(0)
    expect(h.change).toHaveBeenCalledOnce()
    expect(attached).not.toHaveBeenCalled()
    h.frame('murmur.heartbeat', {}, '2-0')
    await vi.advanceTimersByTimeAsync(0)
    expect(attached).toHaveBeenCalledOnce()
  } finally {
    h.client.close()
    vi.useRealTimers()
  }
})

it('drops a pending confirmation if the server subsequently denies the topic', async () => {
  const h = harness(({ topics }) => applied(topics, '2-0'), {
    authorizer: async () => ({ token: 'grant', expires_at: Date.now() / 1000 + 60 }),
  })
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    vi.useFakeTimers()
    const attached = vi.fn()
    const denied = vi.fn()
    h.client.private('orders').error(denied).onAttached(attached)
    await vi.advanceTimersByTimeAsync(0)
    expect(h.change).toHaveBeenCalledOnce()
    h.change.mockImplementation(() => applied(['news', 'other'], '2-0', ['private-orders']))
    h.client.channel('other')
    await vi.advanceTimersByTimeAsync(0)
    expect(denied).toHaveBeenCalledExactlyOnceWith(403)
    h.frame('murmur.heartbeat', {}, '2-0')
    await vi.advanceTimersByTimeAsync(0)
    expect(attached).not.toHaveBeenCalled()
  } finally {
    h.client.close()
    vi.useRealTimers()
  }
})

it('aborts a live subscription change when the page enters the back/forward cache', async () => {
  const page = new EventTarget()
  vi.stubGlobal('addEventListener', page.addEventListener.bind(page))
  vi.stubGlobal('removeEventListener', page.removeEventListener.bind(page))
  const h = harness(() => new Promise<Response>(() => {}))
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    h.client.channel('other')
    await vi.waitFor(() => expect(h.change).toHaveBeenCalledOnce())
    page.dispatchEvent(Object.assign(new Event('pagehide'), { persisted: true }))
    expect(h.changeSignals[0]?.aborted).toBe(true)
    page.dispatchEvent(Object.assign(new Event('pageshow'), { persisted: true }))
    await vi.waitFor(() => expect(h.opens).toHaveBeenCalledTimes(2))
    expect(h.opens).toHaveBeenLastCalledWith(expect.objectContaining({ topics: ['news', 'other'] }))
  } finally {
    h.client.close()
    vi.unstubAllGlobals()
  }
})

it('reconciles a multipart presence snapshot with numbered transitions', async () => {
  const h = harness(({ topics }) => applied(topics), { fetch: async () => Response.json({
    token: 'member-token', expires_at: Math.floor(Date.now() / 1000) + 60,
  }) }, 'credential', true, ['presence'])
  try {
    const topic = 'presence-room'
    const channel = h.client.presence('room')
    const here = vi.fn()
    channel.here(here)
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalled())
    h.frame('murmur.presence.members', { topic, part: 0, position: '9-2', members: [{ id: 'first' }], more: true })
    h.frame('murmur.presence.joined', { topic, data: { id: 'later' } }, '10-2')
    await vi.waitFor(() => expect(h.client.stats().lastEventId).toBe('10-2'))
    expect(channel.members()).toEqual([])
    expect(here).not.toHaveBeenCalled()
    h.frame('murmur.presence.members', { topic, part: 1, position: '9-2', members: [{ id: 'second' }] })
    await vi.waitFor(() => expect(here).toHaveBeenCalledWith([{ id: 'first' }, { id: 'second' }, { id: 'later' }]))
  } finally {
    h.client.close()
  }
})

it.each([false, true])('reports unsupported once before a later upgrade (legacy announcement: %s)', async legacy => {
  let capabilities: string[] | undefined = legacy ? undefined : []
  const h = harness(({ topics }) => applied(topics), { transport: 'fetch', fetch: async () => Response.json({
    token: 'member-token', expires_at: Math.floor(Date.now() / 1000) + 60,
  }) }, 'credential', true, () => capabilities)
  try {
    const topic = 'presence-room'
    const error = vi.fn()
    const here = vi.fn()
    const ordinary = vi.fn()
    const channel = h.client.presence('room').presenceError(error).here(here).listen('.updated', ordinary)
    await vi.waitFor(() => expect(error).toHaveBeenCalledExactlyOnceWith({ reason: 'unsupported' }))
    h.frame('updated', { topic, data: 'payload' }, '2-0')
    await vi.waitFor(() => expect(ordinary).toHaveBeenCalledWith('payload'))
    expect(channel.members()).toEqual([])
    expect(here).not.toHaveBeenCalled()
    h.streams.at(-1)?.close()
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledTimes(2))
    expect(error).toHaveBeenCalledTimes(1)
    capabilities = ['presence']
    h.streams.at(-1)?.close()
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledTimes(3))
    h.frame('murmur.presence.members', { topic, part: 0, position: null, members: [{ id: 'self' }] })
    await vi.waitFor(() => expect(here).toHaveBeenCalledExactlyOnceWith([{ id: 'self' }]))
  } finally {
    h.client.close()
  }
})

it('restarts partial snapshots, applies ordered replay, and diffs a refresh', async () => {
  const h = harness(({ topics }) => applied(topics), { authorizer: async () => ({
    token: 'member-token', expires_at: Math.floor(Date.now() / 1000) + 60,
  }) }, 'credential', true, ['presence'])
  try {
    const topic = 'presence-room'
    const here = vi.fn()
    const joining = vi.fn()
    const leaving = vi.fn()
    const error = vi.fn()
    const channel = h.client.presence('room').here(here).joining(joining).leaving(leaving).presenceError(error)
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    h.frame('murmur.presence.members', { topic, part: 0, position: null, members: [{ id: 'abandoned' }], more: true })
    h.frame('murmur.presence.joined', { topic, data: { id: 'a', info: 10 } }, '5-10')
    h.frame('murmur.presence.joined', { topic, data: { id: 'a', info: 2 } }, '5-2')
    h.frame('murmur.presence.joined', { topic, data: { id: 'covered' } }, '4-0')
    h.frame('murmur.presence.members', { topic, part: 0, position: '5-0', members: [{ id: 'b' }] })
    await vi.waitFor(() => expect(here).toHaveBeenCalledExactlyOnceWith([{ id: 'b' }, { id: 'a', info: 10 }]))
    joining.mockClear()
    h.frame('murmur.presence.joined', { topic, data: { id: 'a', info: 10 } }, '5-10')
    h.frame('murmur.presence.left', { topic, data: { id: 'b' } }, '5-0')
    h.frame('murmur.presence.members', { topic, part: 0, position: '5-10', members: [{ id: 'a', info: { x: 1, y: 2 } }] })
    h.frame('murmur.presence.joined', { topic, data: { id: 'a', info: { y: 2, x: 1 } } }, '6-0')
    h.frame('murmur.presence.failed', { topic, reason: 'full' })
    h.frame('murmur.presence.failed', { topic, reason: 'unavailable' })
    await vi.waitFor(() => expect(error.mock.calls).toEqual([[{ reason: 'full' }], [{ reason: 'unavailable' }]]))
    expect(joining).toHaveBeenCalledExactlyOnceWith({ id: 'a', info: { x: 1, y: 2 } })
    expect(leaving.mock.calls).toEqual([[{ id: 'b' }], [{ id: 'a', info: 10 }]])
    expect(here).toHaveBeenCalledOnce()
    expect(channel.members()).toEqual([{ id: 'a', info: { x: 1, y: 2 } }])
  } finally {
    h.client.close()
  }
})

it('retains only the last 1024 unique transitions across reconnect', async () => {
  const h = harness(({ topics }) => applied(topics), { authorizer: async () => ({
    token: 'member-token', expires_at: Math.floor(Date.now() / 1000) + 60,
  }) }, 'credential', true, ['presence'])
  try {
    const topic = 'presence-room'
    const here = vi.fn()
    const leaving = vi.fn()
    const channel = h.client.presence('room').here(here).leaving(leaving)
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    h.frame('murmur.presence.members', { topic, part: 0, position: null, members: [] })
    for (let i = 1; i <= 1025; i++) {
      h.frame('murmur.presence.joined', { topic, data: { id: String(i) } }, `${i}-0`)
    }
    h.frame('murmur.presence.joined', { topic, data: { id: 'duplicate' } }, '1025-0')
    await vi.waitFor(() => expect(channel.members()).toHaveLength(1025))
    h.streams.at(-1)?.close()
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledTimes(2))
    expect(channel.members()).toHaveLength(1025)
    h.frame('murmur.presence.members', { topic, part: 0, position: '0-0', members: [] })
    await vi.waitFor(() => expect(leaving).toHaveBeenCalledExactlyOnceWith({ id: '1' }))
    expect(channel.members()).toHaveLength(1024)
    expect(here).toHaveBeenCalledOnce()
  } finally {
    h.client.close()
  }
})

it('renews a signed presence grant in place and clears membership on denial', async () => {
  vi.useFakeTimers()
  const now = Math.floor(Date.now() / 1000)
  vi.setSystemTime(now * 1000)
  const topic = 'presence-room'
  const authorize = vi.fn()
    .mockResolvedValueOnce({ token: 'original', expires_at: now + 30 })
    .mockResolvedValueOnce({ token: 'different-member', expires_at: now + 90 })
  const h = harness(() => applied(['news'], null, [topic]), {
    authorizer: authorize, tokenRefreshMarginSeconds: 5,
  }, 'credential', true, ['presence'])
  try {
    const denied = vi.fn()
    const ordinary = vi.fn()
    const channel = h.client.presence('room').error(denied).listen('.updated', ordinary)
    await vi.advanceTimersByTimeAsync(0)
    expect(authorize.mock.calls[0]?.[0]).toEqual([topic])
    expect(h.opens).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({ tokens: ['original'] }))
    h.frame('murmur.presence.members', { topic, part: 0, position: null, members: [{ id: 'old' }] })
    await vi.advanceTimersByTimeAsync(0)
    expect(channel.members()).toEqual([{ id: 'old' }])
    await vi.advanceTimersByTimeAsync(25_000)
    expect(h.change).toHaveBeenCalledExactlyOnceWith({ rev: 1, topics: ['news', topic], tokens: ['different-member'] })
    expect(h.opens).toHaveBeenCalledOnce()
    expect(denied).toHaveBeenCalledExactlyOnceWith(403)
    h.frame('murmur.presence.members', { topic, part: 0, position: null, members: [{ id: 'new' }] })
    h.frame('updated', { topic, data: 42 }, '2-0')
    await vi.advanceTimersByTimeAsync(0)
    expect(channel.members()).toEqual([])
    expect(ordinary).not.toHaveBeenCalled()
  } finally {
    h.client.close()
    vi.useRealTimers()
  }
})

it('takes a fresh snapshot when leaving and rejoining presence in the same tick', async () => {
  const h = harness(({ topics }) => applied(topics), { authorizer: async () => ({
    token: 'member-token', expires_at: Math.floor(Date.now() / 1000) + 60,
  }) }, 'credential', true, ['presence'])
  try {
    const topic = 'presence-room'
    const old = h.client.presence('room')
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    h.frame('murmur.presence.members', { topic, part: 0, position: null, members: [{ id: 'old' }] })
    await vi.waitFor(() => expect(old.members()).toEqual([{ id: 'old' }]))
    h.client.leave('room')
    const here = vi.fn()
    h.client.presence('room').here(here)
    expect(old.members()).toEqual([])
    await vi.waitFor(() => expect(h.opens).toHaveBeenCalledTimes(2), { timeout: 300 })
    expect(h.opens).toHaveBeenLastCalledWith(expect.objectContaining({ fresh: [topic] }))
    h.frame('murmur.presence.members', { topic, part: 0, position: null, members: [{ id: 'new' }] })
    await vi.waitFor(() => expect(here).toHaveBeenCalledExactlyOnceWith([{ id: 'new' }]))
  } finally {
    h.client.close()
  }
})

it('freezes membership through an unsupported stream and reports again for a new channel instance', async () => {
  let capabilities = ['presence']
  const h = harness(({ topics }) => applied(topics), { transport: 'fetch', authorizer: async () => ({
    token: 'member-token', expires_at: Math.floor(Date.now() / 1000) + 60,
  }) }, 'credential', true, () => capabilities)
  try {
    const topic = 'presence-room'
    const errors = vi.fn()
    const here = vi.fn()
    const changes: string[] = []
    const channel = h.client.presence('room').presenceError(errors).here(here)
      .joining(member => changes.push('join ' + member.id)).leaving(member => changes.push('left ' + member.id))
    expect(errors).not.toHaveBeenCalled()
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    h.frame('murmur.presence.members', { topic, part: 0, position: '1-0', members: [{ id: 'a' }] })
    await vi.waitFor(() => expect(here).toHaveBeenCalledOnce())
    capabilities = []
    h.streams.at(-1)?.close()
    await vi.waitFor(() => expect(errors).toHaveBeenCalledExactlyOnceWith({ reason: 'unsupported' }))
    h.frame('murmur.presence.members', { topic, part: 0, position: '2-0', members: [{ id: 'ignored' }] })
    expect(channel.members()).toEqual([{ id: 'a' }])
    capabilities = ['presence']
    h.streams.at(-1)?.close()
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledTimes(3))
    h.frame('murmur.presence.members', { topic, part: 0, position: '3-0', members: [{ id: 'b' }] })
    await vi.waitFor(() => expect(changes).toEqual(['left a', 'join b']))
    expect(here).toHaveBeenCalledOnce()
    capabilities = []
    h.streams.at(-1)?.close()
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledTimes(4))
    expect(errors).toHaveBeenCalledOnce()
    h.client.leave('room')
    const again = vi.fn()
    h.client.presence('room').presenceError(again)
    await vi.waitFor(() => expect(again).toHaveBeenCalledExactlyOnceWith({ reason: 'unsupported' }))
  } finally {
    h.client.close()
  }
})

it('assembles interleaved topics and discards partial snapshots on reconnect and leave', async () => {
  const h = harness(({ topics }) => applied(topics), { authorizer: async topics => ({
    token: 'member-token', channels: topics, expires_at: Math.floor(Date.now() / 1000) + 60,
  }) }, 'credential', true, ['presence'])
  try {
    const hereA = vi.fn()
    const hereB = vi.fn()
    const a = h.client.presence('a').here(hereA)
    h.client.presence('b').here(hereB)
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    const frame = (name: string, id: string, part: number, more = false) =>
      h.frame('murmur.presence.members', { topic: 'presence-' + name, part, position: '1-0', members: [{ id }], more })
    frame('a', 'a0', 0, true)
    frame('b', 'b0', 0, true)
    frame('a', 'a1', 1)
    await vi.waitFor(() => expect(hereA).toHaveBeenCalledExactlyOnceWith([{ id: 'a0' }, { id: 'a1' }]))
    expect(hereB).not.toHaveBeenCalled()
    h.streams.at(-1)?.close()
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledTimes(2))
    frame('b', 'stale', 1)
    frame('a', 'ignored', 0, true)
    h.frame('murmur.heartbeat', {}, '2-0')
    await vi.waitFor(() => expect(h.client.stats().lastEventId).toBe('2-0'))
    h.client.leave('a')
    frame('a', 'late', 1)
    frame('b', 'new', 0)
    await vi.waitFor(() => expect(hereB).toHaveBeenCalledExactlyOnceWith([{ id: 'new' }]))
    expect(a.members()).toEqual([])
    expect(hereA).toHaveBeenCalledOnce()
  } finally {
    h.client.close()
  }
})

it('reauthorizes a denied presence channel and reports the unprefixed name', async () => {
  const topic = 'presence-room'
  const authorize = vi.fn(async () => ({ token: 'member-token', expires_at: Math.floor(Date.now() / 1000) + 60 }))
  const h = harness(({ topics }) => applied(topics), { authorizer: authorize }, 'credential', true, ['presence'])
  try {
    const unauthorized = vi.fn()
    const here = vi.fn()
    h.client.on('unauthorized', unauthorized)
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    h.change.mockReturnValueOnce(applied(['news'], null, [topic]))
    h.client.presence('room').here(here)
    await vi.waitFor(() => expect(unauthorized).toHaveBeenCalledExactlyOnceWith(403, 'room'))
    h.client.reauthorize('room')
    await vi.waitFor(() => expect(h.change).toHaveBeenCalledTimes(2))
    expect(authorize.mock.calls).toHaveLength(2)
    h.frame('murmur.presence.members', { topic, part: 0, position: null, members: [{ id: 'fresh' }] })
    await vi.waitFor(() => expect(here).toHaveBeenCalledExactlyOnceWith([{ id: 'fresh' }]))
  } finally {
    h.client.close()
  }
})

it('routes presence by its full wire topic and reserves membership event names', async () => {
  const h = harness(({ topics }) => applied(topics), { authorizer: async topics => ({
    token: 'grants', channels: topics, expires_at: Math.floor(Date.now() / 1000) + 60,
  }) }, 'credential', true, ['presence'])
  try {
    const ordinary = vi.fn()
    const privateEvent = vi.fn()
    const presenceEvent = vi.fn()
    const reserved = vi.fn()
    const here = vi.fn()
    const alias = h.client.channel('presence-room').listen('.updated', ordinary).listen('.murmur.presence.joined', reserved)
    h.client.private('room').listen('.updated', privateEvent)
    h.client.presence('room').listen('.updated', presenceEvent).here(here)
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    h.frame('murmur.presence.members', { topic: '123456789room', part: 0, position: '1-0', members: [{ id: 'wrong' }] })
    h.frame('murmur.presence.joined', { topic: alias.name, data: { id: 'right' } }, '2-0')
    h.frame('murmur.presence.members', { topic: alias.name, part: 0, position: '2-0', members: [{ id: 'right' }] })
    h.frame('updated', { topic: alias.name, data: 'presence' }, '3-0')
    h.frame('updated', { topic: 'private-room', data: 'private' }, '4-0')
    await vi.waitFor(() => expect(privateEvent).toHaveBeenCalledExactlyOnceWith('private'))
    expect(here).toHaveBeenCalledExactlyOnceWith([{ id: 'right' }])
    expect(ordinary).toHaveBeenCalledExactlyOnceWith('presence')
    expect(presenceEvent).toHaveBeenCalledExactlyOnceWith('presence')
    expect(reserved).not.toHaveBeenCalled()
  } finally {
    h.client.close()
  }
})

it('reopens for a presence rejoin while the live removal response is pending', async () => {
  let finish!: (value: Response) => void
  const pending = new Promise<Response>(resolve => { finish = resolve })
  const h = harness(({ topics }) => applied(topics), { authorizer: async () => ({
    token: 'member', expires_at: Math.floor(Date.now() / 1000) + 60,
  }) }, 'credential', true, ['presence'])
  try {
    h.client.presence('room')
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    h.change.mockReturnValueOnce(pending)
    h.client.leave('room')
    await vi.waitFor(() => expect(h.change).toHaveBeenCalledOnce())
    const here = vi.fn()
    h.client.presence('room').here(here)
    await vi.waitFor(() => expect(h.opens).toHaveBeenCalledTimes(2))
    finish(applied(['news']))
    h.frame('murmur.presence.members', { topic: 'presence-room', part: 0, position: '1-0', members: [{ id: 'a' }] })
    await vi.waitFor(() => expect(here).toHaveBeenCalledOnce())
  } finally {
    finish(applied(['news']))
    h.client.close()
  }
})

it('does not announce unsupported on disconnect or to a denied channel', async () => {
  let capabilities: string[] = []
  const h = harness(({ topics }) => applied(topics), { transport: 'fetch', authorizer: async topics => ({
    token: 'member-token', channels: topics, expires_at: Math.floor(Date.now() / 1000) + 60,
  }) }, 'credential', true, () => capabilities)
  try {
    const early = vi.fn()
    h.client.on('disconnected', () => h.client.presence('late').presenceError(early))
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    capabilities = ['presence']
    h.streams.at(-1)?.close()
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledTimes(2))
    expect(early).not.toHaveBeenCalled()
    const denied = vi.fn()
    const unsupported = vi.fn()
    h.change.mockReturnValueOnce(applied(['news', 'presence-late'], null, ['presence-denied']))
    h.client.presence('denied').error(denied).presenceError(unsupported)
    await vi.waitFor(() => expect(denied).toHaveBeenCalledOnce())
    capabilities = []
    h.streams.at(-1)?.close()
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledTimes(3))
    expect(early).toHaveBeenCalledOnce()
    expect(unsupported).not.toHaveBeenCalled()
  } finally {
    h.client.close()
  }
})

it('requires a fresh capability announcement on a replacement stream', async () => {
  const h = harness(({ topics }) => applied(topics), { authorizer: async () => ({
    token: 'member-token', expires_at: Math.floor(Date.now() / 1000) + 60,
  }) }, '', true, ['presence'], (frame, attempt) => {
    if (attempt === 2) frame('murmur.presence.members', {
      topic: 'presence-room', part: 0, position: '2-0', members: [{ id: 'too-early' }],
    })
  })
  try {
    const here = vi.fn()
    const channel = h.client.presence('room').here(here)
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    h.client.channel('other')
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledTimes(2))
    expect(channel.members()).toEqual([])
    expect(here).not.toHaveBeenCalled()
  } finally {
    h.client.close()
  }
})

it('gets a replacement snapshot after leaving a presence join still awaiting its response', async () => {
  let finish!: (value: Response) => void
  const pending = new Promise<Response>(resolve => { finish = resolve })
  const h = harness(({ topics }) => applied(topics), { authorizer: async () => ({
    token: 'member', expires_at: Math.floor(Date.now() / 1000) + 60,
  }) }, 'credential', true, ['presence'])
  try {
    await vi.waitFor(() => expect(h.ready).toHaveBeenCalledOnce())
    h.change.mockReturnValueOnce(pending)
    const oldHere = vi.fn()
    h.client.presence('room').here(oldHere)
    await vi.waitFor(() => expect(h.change).toHaveBeenCalledOnce())
    h.frame('murmur.presence.members', { topic: 'presence-room', part: 0, position: '1-0', members: [{ id: 'a' }] })
    await vi.waitFor(() => expect(oldHere).toHaveBeenCalledOnce())
    h.client.leave('room')
    const newHere = vi.fn()
    h.client.presence('room').here(newHere)
    await vi.waitFor(() => expect(h.opens).toHaveBeenCalledTimes(2))
    h.frame('murmur.presence.members', { topic: 'presence-room', part: 0, position: '2-0', members: [{ id: 'b' }] })
    await vi.waitFor(() => expect(newHere).toHaveBeenCalledExactlyOnceWith([{ id: 'b' }]))
  } finally {
    finish(applied(['news', 'presence-room']))
    h.client.close()
  }
})
