import { expect, it, vi } from 'vitest'
import { FetchSource } from '../src/fetch-source.js'

it('posts JSON and streams split UTF-8 and CRLF through EOF', async () => {
  const bytes = new TextEncoder().encode('event: sample\r\ndata: first\r\ndata: é\r\n\r\ndata: partial\r\n')
  const fieldSplit = bytes.indexOf(13, bytes.indexOf(13) + 1) + 1
  const split = bytes.indexOf(195) + 1
  const fetch = vi.fn<typeof globalThis.fetch>(async () => new Response(new ReadableStream({
    start(controller) {
      for (const chunk of [bytes.slice(0, fieldSplit), bytes.slice(fieldSplit, split), bytes.slice(split)]) controller.enqueue(chunk)
      controller.close()
    },
  }), { headers: { 'Content-Type': 'text/event-stream; charset=utf-8' } }))
  const source = new FetchSource('/sse', { fetch, body: { topics: ['news'] }, credentials: 'include', lastEventId: '5-0' })
  const events: string[] = []
  source.addEventListener('open', () => events.push('open'))
  source.addEventListener('sample', event => events.push((event as MessageEvent).data))
  source.addEventListener('message', event => events.push((event as MessageEvent).data))
  source.addEventListener('error', () => events.push('error'))
  await vi.waitFor(() => expect(events).toContain('error'))
  expect(events).toEqual(['open', 'first\né', 'error'])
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
  await new Promise(resolve => setTimeout(resolve, 20))
  expect(error).not.toHaveBeenCalled()
})

it('ignores stream retry fields when EOF causes a reconnect', async () => {
  const source = new FetchSource('/sse', {
    fetch: async () => new Response('retry: 3000\n\n', { headers: { 'Content-Type': 'text/event-stream' } }),
    body: {}, credentials: 'same-origin',
  })
  const error = await new Promise<Event>(resolve => source.addEventListener('error', resolve))
  expect(error).not.toHaveProperty('retryAfterMs', 3000)
  source.close()
})

it('cancels an error body once the byte limit is reached', async () => {
  const cancel = vi.fn()
  const source = new FetchSource('/sse', {
    fetch: async () => new Response(new ReadableStream({
      start(controller) {
        controller.enqueue(new TextEncoder().encode('{"error":"origin_not_allowed"}'.padEnd(1024) + 'invalid'))
      },
      cancel,
    }), { status: 403 }),
    body: {}, credentials: 'same-origin',
  })
  const error = vi.fn()
  source.addEventListener('error', error)
  try {
    await vi.waitFor(() => expect(error).toHaveBeenCalledWith(expect.objectContaining({ code: 'origin_not_allowed' })))
    expect(cancel).toHaveBeenCalledOnce()
  } finally {
    source.close()
  }
})

it('cancels a late response after close without emitting any events', async () => {
  const cancel = vi.fn()
  let resolveResponse: ((response: Response) => void) | undefined
  const source = new FetchSource('/sse', {
    fetch: () => new Promise(resolve => { resolveResponse = resolve }),
    body: {}, credentials: 'same-origin',
  })
  const event = vi.fn()
  for (const name of ['open', 'message', 'error']) source.addEventListener(name, event)
  await vi.waitFor(() => expect(resolveResponse).toBeDefined())
  source.close()
  resolveResponse?.(new Response(new ReadableStream({
    start(controller) {
      controller.enqueue(new TextEncoder().encode('data: late\n\n'))
    },
    cancel,
  }), { headers: { 'Content-Type': 'text/event-stream' } }))
  await vi.waitFor(() => expect(cancel).toHaveBeenCalledOnce())
  expect(event).not.toHaveBeenCalled()
})

it('reports a short error body even when the server leaves it open', async () => {
  const cancel = vi.fn()
  const source = new FetchSource('/sse', {
    fetch: async () => new Response(new ReadableStream({
      start(controller) {
        controller.enqueue(new TextEncoder().encode('{"error":"origin_not_allowed"}'))
      },
      cancel,
    }), { status: 403 }),
    body: {}, credentials: 'same-origin',
  })
  const error = vi.fn()
  source.addEventListener('error', error)
  try {
    await vi.waitFor(() => expect(error).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({ status: 403, code: 'origin_not_allowed' }),
    ), { timeout: 2000 })
    expect(cancel).toHaveBeenCalledOnce()
  } finally {
    source.close()
  }
})
