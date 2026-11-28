import { expect, it, vi } from 'vitest'
import { FetchSource } from '../src/fetch-source.js'

it('posts JSON and streams split UTF-8 and CRLF through EOF', async () => {
  const bytes = new TextEncoder().encode('event: sample\r\ndata: é\r\n\r\n')
  const split = bytes.indexOf(195) + 1
  const fetch = vi.fn<typeof globalThis.fetch>(async () => new Response(new ReadableStream({
    start(controller) {
      for (const chunk of [bytes.slice(0, split), bytes.slice(split, -1), bytes.slice(-1)]) controller.enqueue(chunk)
      controller.close()
    },
  }), { headers: { 'Content-Type': 'text/event-stream; charset=utf-8' } }))
  const source = new FetchSource('/sse', { fetch, body: { topics: ['news'] }, credentials: 'include', lastEventId: '5-0' })
  const events: string[] = []
  source.addEventListener('open', () => events.push('open'))
  source.addEventListener('sample', event => events.push((event as MessageEvent).data))
  await new Promise(resolve => source.addEventListener('error', resolve))
  expect(events).toEqual(['open', 'é'])
  expect(fetch).toHaveBeenCalledWith('/sse', expect.objectContaining({
    method: 'POST', cache: 'no-store', credentials: 'include', body: '{"topics":["news"]}',
  }))
  const headers = new Headers(fetch.mock.calls[0]?.[1]?.headers)
  expect(headers.get('Last-Event-ID')).toBe('5-0')
  expect(headers.get('Accept')).toBe('text/event-stream')
  expect(headers.get('Content-Type')).toBe('application/json')
  source.close()
})

it.each([
  [503, '', { 'Retry-After': '7' }, { status: 503, retryAfterMs: 7000 }],
  [403, '{"error":"origin_not_allowed"}', {}, { status: 403, code: 'origin_not_allowed' }],
  [200, 'ordinary response', {}, { status: 200 }],
] as const)('reports invalid stream response %s', async (status, body, headers, expected) => {
  const source = new FetchSource('/sse', {
    fetch: async () => new Response(body, { status, headers }), body: {}, credentials: 'same-origin',
  })
  const open = vi.fn()
  source.addEventListener('open', open)
  const error = await new Promise(resolve => source.addEventListener('error', resolve))
  expect(error).toMatchObject(expected)
  expect(open).not.toHaveBeenCalled()
  source.close()
})

it('reports a rejected fetch', async () => {
  const source = new FetchSource('/sse', {
    fetch: async () => { throw new TypeError('offline') }, body: {}, credentials: 'same-origin',
  })
  expect(await new Promise(resolve => source.addEventListener('error', resolve))).toMatchObject({ type: 'error' })
  source.close()
})

it('aborts on close and suppresses the resulting rejection', async () => {
  let signal: AbortSignal | null | undefined
  const source = new FetchSource('/sse', {
    fetch: async (_url, init) => {
      signal = init?.signal
      return new Promise((_, reject) => signal?.addEventListener('abort', () => reject(signal?.reason)))
    },
    body: {}, credentials: 'same-origin',
  })
  const error = vi.fn()
  source.addEventListener('error', error)
  await vi.waitFor(() => expect(signal).toBeDefined())
  source.close()
  expect(signal?.aborted).toBe(true)
  await Promise.resolve()
  expect(error).not.toHaveBeenCalled()
})
