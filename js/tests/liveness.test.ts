import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { Murmur, type MurmurOptions } from '../src/client.js'
import { FakeEventSource } from './fake-event-source.js'

let client: Murmur | undefined

beforeEach(() => {
  vi.useFakeTimers()
  FakeEventSource.instances.length = 0
})

afterEach(() => {
  client?.close()
  client = undefined
  vi.unstubAllGlobals()
  vi.useRealTimers()
})

async function open(options: Partial<MurmurOptions> = {}, heartbeat?: number) {
  client = new Murmur({
    url: 'https://example.test/sse', EventSource: FakeEventSource, retryMs: 10, retryJitter: 0, ...options,
  })
  client.channel('news')
  await vi.advanceTimersByTimeAsync(0)
  const source = FakeEventSource.instances[0]!
  source.dispatchEvent(new Event('open'))
  source.emit('murmur.connected', { connection_id: 'a'.repeat(32), protocol: 1, heartbeat }, '')
  source.emit('murmur.attached', {}, '5-0')
  return { client, source }
}

function browser() {
  const page = new EventTarget()
  const document = Object.assign(new EventTarget(), { visibilityState: 'visible' })
  const add = vi.fn(page.addEventListener.bind(page))
  const remove = vi.fn(page.removeEventListener.bind(page))
  vi.stubGlobal('addEventListener', add)
  vi.stubGlobal('removeEventListener', remove)
  vi.stubGlobal('document', document)
  return { page, document, add, remove }
}

it('retries a silent EventSource with its current cursor after the advertised timeout', async () => {
  const { client, source } = await open({}, 1)
  await vi.advanceTimersByTimeAsync(6999)
  expect(source.closed).toBe(false)
  await vi.advanceTimersByTimeAsync(1)
  expect(source.closed).toBe(true)
  expect(client.stats()).toMatchObject({ staleReconnects: 1, disconnections: 1, channels: 1 })
  expect(FakeEventSource.instances).toHaveLength(1)
  await vi.advanceTimersByTimeAsync(10)
  expect(new URL(FakeEventSource.instances[1]!.url).searchParams.get('lastEventId')).toBe('5-0')
})

it('retries a silent fetch stream with its current cursor', async () => {
  const body = 'event: murmur.connected\ndata: {"heartbeat":1}\n\nevent: murmur.attached\nid: 5-0\ndata: {}\n\n'
  const streamFetch = vi.fn<typeof fetch>(async () => new Response(new ReadableStream({
    start(controller) { controller.enqueue(new TextEncoder().encode(body)) },
  }), { headers: { 'Content-Type': 'text/event-stream' } }))
  client = new Murmur({ url: 'https://example.test/sse', transport: 'fetch', streamFetch, retryMs: 10, retryJitter: 0 })
  client.channel('news')
  await vi.advanceTimersByTimeAsync(0)
  await vi.advanceTimersByTimeAsync(7010)
  expect(client.stats().staleReconnects).toBe(1)
  expect(streamFetch).toHaveBeenCalledTimes(2)
  expect(new Headers(streamFetch.mock.calls[1]![1]?.headers).get('Last-Event-ID')).toBe('5-0')
})

it('keeps a stream alive on heartbeat activity alone', async () => {
  const { client, source } = await open({}, 1)
  for (let index = 0; index < 10; index++) {
    await vi.advanceTimersByTimeAsync(1000)
    source.emit('murmur.heartbeat', {}, '')
  }
  expect(client.stats().staleReconnects).toBe(0)
  expect(source.closed).toBe(false)
})

it.each([[undefined, undefined], [false, 1]] as const)('runs without a watchdog with timeout %s and advertised interval %s', async (heartbeatTimeoutMs, heartbeat) => {
  const { client, source } = await open({ heartbeatTimeoutMs }, heartbeat)
  await vi.advanceTimersByTimeAsync(60_000)
  expect(client.stats().staleReconnects).toBe(0)
  expect(source.closed).toBe(false)
  expect(vi.getTimerCount()).toBe(0)
})

it('applies the explicit timeout to an independent stream connected to an older server', async () => {
  client = new Murmur({ url: 'https://example.test/sse', EventSource: FakeEventSource, heartbeatTimeoutMs: 25, retryMs: 10, retryJitter: 0 })
  client.stream('/stream')
  await vi.advanceTimersByTimeAsync(0)
  const source = FakeEventSource.instances[0]!
  source.dispatchEvent(new Event('open'))
  source.emit('murmur.attached', {}, '5-0')
  await vi.advanceTimersByTimeAsync(35)
  expect(FakeEventSource.instances[1]?.url).toBe('/stream?lastEventId=5-0')
})

it.each(['heartbeatTimeoutMs', 'closeWhenHiddenMs'] as const)('validates %s before opening', option => {
  for (const value of [0, -1, Infinity, NaN]) {
    expect(() => new Murmur({ url: 'https://example.test/sse', [option]: value })).toThrow(RangeError)
  }
})

it('skips pending backoff on online without a document', async () => {
  const { page } = browser()
  vi.stubGlobal('document', undefined)
  const { source } = await open({ retryMs: 30_000 })
  source.fail()
  page.dispatchEvent(new Event('online'))
  await vi.advanceTimersByTimeAsync(0)
  expect(FakeEventSource.instances).toHaveLength(2)
})

it.each(['online', 'visibilitychange', 'pageshow', 'resume'])('reconnects a stale stream on %s without waiting for a throttled timer', async signal => {
  const { page, document } = browser()
  const { client, source } = await open({}, 1)
  document.visibilityState = 'hidden'
  document.dispatchEvent(new Event('visibilitychange'))
  vi.setSystemTime(Date.now() + (signal === 'online' ? 6001 : 7001))
  document.visibilityState = 'visible'
  const target = ['visibilitychange', 'resume'].includes(signal) ? document : page
  target.dispatchEvent(new Event(signal))
  await vi.advanceTimersByTimeAsync(0)
  expect(source.closed).toBe(true)
  expect(FakeEventSource.instances).toHaveLength(2)
  expect(client.stats().staleReconnects).toBe(1)
})

it('suspends for a persisted pagehide and resumes the current cursor', async () => {
  const { page } = browser()
  const { source } = await open({}, 1)
  page.dispatchEvent(Object.assign(new Event('pagehide'), { persisted: true }))
  expect(source.closed).toBe(true)
  expect(vi.getTimerCount()).toBe(0)
  page.dispatchEvent(Object.assign(new Event('pageshow'), { persisted: true }))
  await vi.advanceTimersByTimeAsync(0)
  expect(new URL(FakeEventSource.instances[1]!.url).searchParams.get('lastEventId')).toBe('5-0')
})

it('suspends after the hidden delay and resumes on visibility', async () => {
  const { document } = browser()
  const { source } = await open({ closeWhenHiddenMs: 25 })
  document.visibilityState = 'hidden'
  document.dispatchEvent(new Event('visibilitychange'))
  await vi.advanceTimersByTimeAsync(24)
  expect(source.closed).toBe(false)
  await vi.advanceTimersByTimeAsync(1)
  expect(source.closed).toBe(true)
  document.visibilityState = 'visible'
  document.dispatchEvent(new Event('visibilitychange'))
  await vi.advanceTimersByTimeAsync(0)
  expect(new URL(FakeEventSource.instances[1]!.url).searchParams.get('lastEventId')).toBe('5-0')
})

it('disables all lifecycle listeners on request', async () => {
  const { add, document } = browser()
  const listen = vi.spyOn(document, 'addEventListener')
  await open({ lifecycle: false, closeWhenHiddenMs: 25 })
  expect(add).not.toHaveBeenCalled()
  expect(listen).not.toHaveBeenCalled()
})

it('removes lifecycle listeners and clears watchdog and hidden timers on close', async () => {
  const { add, remove, document } = browser()
  const listen = vi.spyOn(document, 'addEventListener')
  const unlisten = vi.spyOn(document, 'removeEventListener')
  const { client } = await open({ closeWhenHiddenMs: 25 }, 1)
  document.visibilityState = 'hidden'
  document.dispatchEvent(new Event('visibilitychange'))
  expect(vi.getTimerCount()).toBe(2)
  client.close()
  expect(add.mock.calls.map(([event]) => event).sort()).toEqual(['online', 'pagehide', 'pageshow'])
  expect(remove.mock.calls).toEqual(add.mock.calls)
  expect(listen.mock.calls.map(([event]) => event).sort()).toEqual(['resume', 'visibilitychange'])
  expect(unlisten.mock.calls).toEqual(listen.mock.calls)
  expect(vi.getTimerCount()).toBe(0)
})
