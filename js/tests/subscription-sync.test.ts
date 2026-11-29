import { expect, it, vi } from 'vitest'
import { SubscriptionSync } from '../src/subscription-sync.js'

it('sends the full request and adopts the server revision', async () => {
  const fetch = vi.fn<typeof globalThis.fetch>()
    .mockResolvedValueOnce(Response.json({ error: 'stale_revision', rev: 8 }, { status: 409 }))
    .mockResolvedValueOnce(Response.json({ rev: 9, topics: ['news'], denied: [], expires_at: null, position: '2-0' }))
  const sync = new SubscriptionSync({ fetch, url: 'https://example.test/custom/sse', timeoutMs: 100, credentials: 'include' })
  const signal = new AbortController().signal
  expect(sync.available).toBe(false)
  sync.reset('key')
  expect(sync.available).toBe(true)
  expect(await sync.send(['news'], ['grant'], signal)).toEqual({ kind: 'stale', rev: 8 })
  expect(await sync.send(['news'], [], signal)).toEqual({
    kind: 'applied', topics: ['news'], denied: [], expiresAt: null, position: '2-0',
  })
  const [url, init] = fetch.mock.calls[0]!
  expect(String(url)).toBe('https://example.test/custom/sse/subscriptions')
  expect(init).toMatchObject({ method: 'POST', credentials: 'include', headers: {
    Authorization: 'Bearer key', 'Content-Type': 'application/json',
  } })
  expect(JSON.parse(String(init?.body))).toEqual({ rev: 1, topics: ['news'], tokens: ['grant'] })
  expect(JSON.parse(String(fetch.mock.calls[1]?.[1]?.body)).rev).toBe(9)
})

it.each([
  [400, {}, 'reconnect'], [401, {}, 'reconnect'], [403, {}, 'reconnect'],
  [404, {}, 'reconnect'], [409, { error: 'not_attached' }, 'reconnect'],
  [413, {}, 'reconnect'], [422, {}, 'invalid_token'], [429, {}, 'retry'], [503, {}, 'reconnect'],
] as const)('classifies HTTP %s as %s', async (status, body, kind) => {
  const sync = new SubscriptionSync({
    fetch: async () => Response.json(body, { status }), url: 'https://example.test/sse', timeoutMs: 100, credentials: 'same-origin',
  })
  sync.reset('key')
  const answer = await sync.send(['news'], [], new AbortController().signal)
  expect(answer.kind).toBe(kind)
  if (answer.kind === 'retry') expect(answer.delayMs).toBeGreaterThan(0)
})

it.each(['network', 'timeout', 'body timeout'])('falls back on %s', async failure => {
  const sync = new SubscriptionSync({
    fetch: async () => {
      if (failure === 'network') throw new TypeError('offline')
      if (failure === 'body timeout') return new Response(new ReadableStream())
      return new Promise<Response>(() => {})
    },
    url: 'https://example.test/sse', timeoutMs: 5, credentials: 'same-origin',
  })
  sync.reset('key')
  expect(await sync.send(['news'], [], new AbortController().signal)).toEqual({ kind: 'reconnect', transportFailed: true })
})

it.each([['500', 60_000], ['invalid', 1000]])('bounds Retry-After %s', async (header, delayMs) => {
  const sync = new SubscriptionSync({
    fetch: async () => new Response(null, { status: 429, headers: { 'Retry-After': header } }),
    url: 'https://example.test/sse', timeoutMs: 100, credentials: 'same-origin',
  })
  sync.reset('key')
  expect(await sync.send(['news'], [], new AbortController().signal)).toEqual({ kind: 'retry', delayMs })
})

it.each([' '.repeat(65_537) + '{"topics":[],"denied":[],"expires_at":null,"position":null}', '{'])(
  'rejects an oversized or malformed reply %#', async body => {
    const sync = new SubscriptionSync({
      fetch: async () => new Response(body),
      url: 'https://example.test/sse', timeoutMs: 100, credentials: 'same-origin',
    })
    sync.reset('key')
    expect(await sync.send(['news'], [], new AbortController().signal)).toEqual({ kind: 'reconnect' })
  },
)

it('starts revisions at one on each connection and ignores stale replies from previous connections', async () => {
  let resolveOld!: (response: Response) => void
  const fetch = vi.fn<typeof globalThis.fetch>()
    .mockImplementationOnce(() => new Promise(resolve => { resolveOld = resolve }))
    .mockImplementation(async () => new Response(null, { status: 404 }))
  const sync = new SubscriptionSync({ fetch, url: 'https://example.test/sse', timeoutMs: 100, credentials: 'include' })
  const signal = new AbortController().signal
  sync.reset('key')
  const old = sync.send(['news'], [], signal)
  sync.reset('key')
  await sync.send(['news'], [], signal)
  resolveOld(Response.json({ error: 'stale_revision', rev: 42 }, { status: 409 }))
  expect(await old).toEqual({ kind: 'stale', rev: 42 })
  await sync.send(['news'], [], signal)
  expect(fetch.mock.calls.map(([, init]) => JSON.parse(String(init?.body)).rev)).toEqual([1, 1, 2])
})

it('rejects an invalid attach position', async () => {
  const sync = new SubscriptionSync({
    fetch: async () => Response.json({ topics: ['news'], denied: [], expires_at: null, position: 'bad-id' }),
    url: 'https://example.test/sse', timeoutMs: 100, credentials: 'same-origin',
  })
  sync.reset('key')
  expect(await sync.send(['news'], [], new AbortController().signal)).toEqual({ kind: 'reconnect' })
})

it('classifies an interrupted reply body as a transport failure', async () => {
  const sync = new SubscriptionSync({
    fetch: async () => new Response(new ReadableStream({
      start(controller) { controller.error(new Error('connection dropped')) },
    })),
    url: 'https://example.test/sse', timeoutMs: 100, credentials: 'same-origin',
  })
  sync.reset('key')
  expect(await sync.send(['news'], [], new AbortController().signal)).toEqual({ kind: 'reconnect', transportFailed: true })
})

it('discards old-generation whisper results and clears whisper deadlines', async () => {
  vi.useFakeTimers()
  try {
    let finish!: (response: Response) => void
    const fetch = vi.fn<typeof globalThis.fetch>()
      .mockImplementationOnce(() => new Promise(resolve => { finish = resolve }))
      .mockResolvedValue(new Response(null, { status: 204 }))
    const sync = new SubscriptionSync({
      fetch, url: 'https://example.test/sse', timeoutMs: 100, credentials: 'same-origin',
    })
    sync.reset('key')
    const sending = sync.whisper('private-room', 'client-typing', {})
    expect(vi.getTimerCount()).toBe(1)
    sync.reset('key')
    finish(new Response(null, { status: 202 }))
    expect(await sending).toBe(false)
    expect(vi.getTimerCount()).toBe(0)
    expect(await sync.whisper('private-room', 'client-typing', {})).toBe(false)
    expect(vi.getTimerCount()).toBe(0)
  } finally {
    vi.useRealTimers()
  }
})
