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
  expect(await sync.send(['news'], [], new AbortController().signal)).toEqual({ kind: 'reconnect' })
})
