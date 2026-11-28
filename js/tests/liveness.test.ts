import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { Murmur, type MurmurOptions } from '../src/client.js'
import { FakeEventSource } from './fake-event-source.js'

/** The client to close after the current case. */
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

/** Opens an injected stream and sends its handshake. */
async function open(options: Partial<MurmurOptions> = {}, heartbeat?: unknown) {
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

/** Installs isolated browser lifecycle targets. */
function browser(visibilityState = 'visible') {
  const page = new EventTarget()
  const document = Object.assign(new EventTarget(), { visibilityState, cookie: '' })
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

it('wakes at the server retry floor while skipping the remaining client backoff', async () => {
  const { document } = browser()
  const fetch = vi.fn<typeof globalThis.fetch>().mockResolvedValue(
    new Response(null, { status: 429, headers: { 'Retry-After': '30' } }),
  )
  client = new Murmur({ url: 'https://example.test/sse', EventSource: FakeEventSource, fetch, retryMs: 60_000 })
  client.private('news')
  await vi.advanceTimersByTimeAsync(0)
  for (let index = 0; index < 5; index++) {
    document.dispatchEvent(new Event('visibilitychange'))
    await vi.advanceTimersByTimeAsync(0)
  }
  await vi.advanceTimersByTimeAsync(29_999)
  expect(fetch).toHaveBeenCalledTimes(1)
  await vi.advanceTimersByTimeAsync(1)
  expect(fetch).toHaveBeenCalledTimes(2)
})

it('disables online staleness while continuing to wake pending retries', async () => {
  const { page } = browser()
  const { source } = await open({ heartbeatTimeoutMs: false }, 1)
  vi.setSystemTime(Date.now() + 7000)
  page.dispatchEvent(new Event('online'))
  expect(source.closed).toBe(false)
  source.fail()
  page.dispatchEvent(new Event('online'))
  await vi.advanceTimersByTimeAsync(0)
  expect(FakeEventSource.instances).toHaveLength(2)
})

it('keeps a terminal stream failure across a hidden and visible cycle', async () => {
  const { document } = browser()
  const streamFetch = vi.fn<typeof fetch>(async () => new Response(null, { status: 400 }))
  client = new Murmur({ url: 'https://example.test/sse', transport: 'fetch', streamFetch, closeWhenHiddenMs: 25 })
  const status = vi.fn()
  client.onConnectionPreparation(status)
  client.channel('news')
  await vi.advanceTimersByTimeAsync(0)
  expect(status).toHaveBeenLastCalledWith('failed')
  document.visibilityState = 'hidden'
  document.dispatchEvent(new Event('visibilitychange'))
  await vi.advanceTimersByTimeAsync(25)
  document.visibilityState = 'visible'
  document.dispatchEvent(new Event('visibilitychange'))
  await vi.advanceTimersByTimeAsync(0)
  expect(streamFetch).toHaveBeenCalledOnce()
  expect(status).toHaveBeenLastCalledWith('failed')
})

it('suspends when installed in an already-hidden document', async () => {
  browser('hidden')
  const { source } = await open({ closeWhenHiddenMs: 25 })
  await vi.advanceTimersByTimeAsync(25)
  expect(source.closed).toBe(true)
})

it('refreshes the watchdog on application events without replacing the pending timer', async () => {
  const { client, source } = await open({ heartbeatTimeoutMs: 100 }, 1)
  client.channel('news').listen('.updated', vi.fn())
  await vi.advanceTimersByTimeAsync(90)
  const schedule = vi.spyOn(globalThis, 'setTimeout')
  try {
    source.emit('updated', { topic: 'news', data: {} }, '6-0')
    expect(schedule).not.toHaveBeenCalled()
  } finally {
    schedule.mockRestore()
  }
  await vi.advanceTimersByTimeAsync(99)
  expect(source.closed).toBe(false)
  await vi.advanceTimersByTimeAsync(1)
  expect(source.closed).toBe(true)
  expect(client.stats().lastEventId).toBe('6-0')
})

it('cancels the hidden timer when the document becomes visible', async () => {
  const { document } = browser()
  const { source } = await open({ closeWhenHiddenMs: 25 })
  document.visibilityState = 'hidden'
  document.dispatchEvent(new Event('visibilitychange'))
  document.visibilityState = 'visible'
  document.dispatchEvent(new Event('visibilitychange'))
  expect(vi.getTimerCount()).toBe(0)
  await vi.advanceTimersByTimeAsync(25)
  expect(source.closed).toBe(false)
})

it('only suspends on a persisted pagehide', async () => {
  const { page } = browser()
  const { source } = await open()
  page.dispatchEvent(Object.assign(new Event('pagehide'), { persisted: false }))
  expect(source.closed).toBe(false)
})

it('requires a persisted pageshow before opening a cached page, even after a join', async () => {
  const { page, document } = browser()
  const { client } = await open({ closeWhenHiddenMs: 25 }, 1)
  const disconnected = vi.fn()
  client.on('disconnected', disconnected)
  document.visibilityState = 'hidden'
  document.dispatchEvent(new Event('visibilitychange'))
  page.dispatchEvent(Object.assign(new Event('pagehide'), { persisted: true }))
  expect(vi.getTimerCount()).toBe(0)
  expect(disconnected).toHaveBeenCalledOnce()

  client.channel('other')
  page.dispatchEvent(new Event('online'))
  document.dispatchEvent(new Event('resume'))
  document.visibilityState = 'visible'
  document.dispatchEvent(new Event('visibilitychange'))
  page.dispatchEvent(Object.assign(new Event('pageshow'), { persisted: false }))
  await vi.advanceTimersByTimeAsync(100)
  expect(FakeEventSource.instances).toHaveLength(1)
  page.dispatchEvent(Object.assign(new Event('pageshow'), { persisted: true }))
  await vi.advanceTimersByTimeAsync(0)
  expect(new URL(FakeEventSource.instances[1]!.url).searchParams.get('topics')).toBe('news,other')
})

it('keeps a hidden-close suspension across pageshow while still hidden', async () => {
  const { page, document } = browser()
  await open({ closeWhenHiddenMs: 25 })
  document.visibilityState = 'hidden'
  document.dispatchEvent(new Event('visibilitychange'))
  await vi.advanceTimersByTimeAsync(25)
  page.dispatchEvent(Object.assign(new Event('pageshow'), { persisted: true }))
  await vi.advanceTimersByTimeAsync(0)
  expect(FakeEventSource.instances).toHaveLength(1)
})

it.each([-1, 0, NaN, Infinity, '1', null])('ignores invalid advertised heartbeat %s', async heartbeat => {
  const { source } = await open()
  const value = heartbeat === Infinity ? '1e999' : heartbeat === '1' ? '"1"' : String(heartbeat)
  source.dispatchEvent(new MessageEvent('murmur.connected', { data: '{"heartbeat":' + value + '}' }))
  expect(vi.getTimerCount()).toBe(0)
  await vi.advanceTimersByTimeAsync(10_000)
  expect(source.closed).toBe(false)
})

it('does not run a stale check before the stream opens', async () => {
  const { page } = browser()
  client = new Murmur({ url: 'https://example.test/sse', EventSource: FakeEventSource, heartbeatTimeoutMs: 25 })
  client.channel('news')
  await vi.advanceTimersByTimeAsync(30)
  page.dispatchEvent(new Event('pageshow'))
  expect(FakeEventSource.instances[0]?.closed).toBe(false)
})

it('rechecks the hidden deadline when the clock moves backwards', async () => {
  const { document } = browser()
  const { source } = await open({ closeWhenHiddenMs: 25 })
  document.visibilityState = 'hidden'
  document.dispatchEvent(new Event('visibilitychange'))
  vi.setSystemTime(Date.now() - 10)
  await vi.advanceTimersByTimeAsync(25)
  expect(source.closed).toBe(false)
  await vi.advanceTimersByTimeAsync(10)
  expect(source.closed).toBe(true)
})

it('does not suspend when the document is no longer hidden at the deadline', async () => {
  const { document } = browser()
  const { source } = await open({ closeWhenHiddenMs: 25 })
  document.visibilityState = 'hidden'
  document.dispatchEvent(new Event('visibilitychange'))
  document.visibilityState = 'visible'
  await vi.advanceTimersByTimeAsync(25)
  expect(source.closed).toBe(false)
})

it('clears a pending attachment and handles a repeated cached pagehide only once', async () => {
  const { page, document } = browser()
  class ObservedClient extends Murmur {
    /** Returns the number of joins waiting for attachment on this attempt. */
    public get pendingJoins(): number {
      return this.attemptSubscriptions.length
    }

    /** Observes lifecycle wakes sent to the transport. */
    public observeWake() {
      return vi.spyOn(this.transport, 'wake')
    }
  }
  const observed = new ObservedClient({ url: 'https://example.test/sse', EventSource: FakeEventSource })
  client = observed
  const wake = observed.observeWake()
  const status = vi.fn()
  client.onConnectionPreparation(status)
  client.channel('news')
  await vi.advanceTimersByTimeAsync(0)
  expect(observed.pendingJoins).toBe(1)
  const hide = () => page.dispatchEvent(Object.assign(new Event('pagehide'), { persisted: true }))
  hide()
  hide()
  page.dispatchEvent(new Event('online'))
  document.dispatchEvent(new Event('resume'))
  expect(wake).not.toHaveBeenCalled()
  expect(observed.pendingJoins).toBe(0)
  expect(status.mock.calls).toEqual([['connecting'], ['disconnected']])
})

it('watches the replacement stream after an ordinary error', async () => {
  const { client, source } = await open({}, 1)
  source.fail()
  await vi.advanceTimersByTimeAsync(10)
  const second = FakeEventSource.instances[1]!
  second.dispatchEvent(new Event('open'))
  second.emit('murmur.connected', { connection_id: 'a'.repeat(32), protocol: 1, heartbeat: 1 }, '')
  second.emit('murmur.attached', {}, '5-0')
  await vi.advanceTimersByTimeAsync(7000)
  expect(second.closed).toBe(true)
  expect(client.stats().staleReconnects).toBe(1)
})

it('waits for the full watchdog timeout when the page becomes visible', async () => {
  const { document } = browser()
  const { source } = await open({}, 1)
  vi.setSystemTime(Date.now() + 6000)
  document.dispatchEvent(new Event('visibilitychange'))
  expect(source.closed).toBe(false)
  vi.setSystemTime(Date.now() + 1000)
  document.dispatchEvent(new Event('visibilitychange'))
  expect(source.closed).toBe(true)
})

it('keeps a longer configured timeout on network recovery', async () => {
  const { page } = browser()
  const { source } = await open({ heartbeatTimeoutMs: 120_000 }, 20)
  vi.setSystemTime(Date.now() + 26_000)
  page.dispatchEvent(new Event('online'))
  expect(source.closed).toBe(false)
  vi.setSystemTime(Date.now() + 94_000)
  page.dispatchEvent(new Event('online'))
  expect(source.closed).toBe(true)
})

it('opens a stream for a new channel during a server retry delay', async () => {
  const fetch = vi.fn<typeof globalThis.fetch>().mockResolvedValue(
    new Response(null, { status: 429, headers: { 'Retry-After': '3' } }),
  )
  client = new Murmur({ url: 'https://example.test/sse', EventSource: FakeEventSource, fetch, retryMs: 10, retryJitter: 0 })
  client.private('news')
  await vi.advanceTimersByTimeAsync(0)
  expect(fetch).toHaveBeenCalledOnce()
  client.leave('news')
  client.channel('public')
  await vi.advanceTimersByTimeAsync(0)
  expect(FakeEventSource.instances).toHaveLength(1)
})

it('does not report a disconnection when suspended before the stream opens', async () => {
  const { page } = browser()
  client = new Murmur({ url: 'https://example.test/sse', EventSource: FakeEventSource, retryMs: 10, retryJitter: 0 })
  const disconnected = vi.fn()
  client.on('disconnected', disconnected)
  client.channel('news')
  await vi.advanceTimersByTimeAsync(0)
  page.dispatchEvent(Object.assign(new Event('pagehide'), { persisted: true }))
  expect(disconnected).not.toHaveBeenCalled()
})
