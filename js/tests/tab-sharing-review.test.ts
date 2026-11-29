import Echo from 'laravel-echo'
import { MurmurConnector } from '../src/echo'
import { afterEach, expect, it, vi } from 'vitest'
import { Murmur } from '../src/client'
import { FakeEventSource } from './fake-event-source'
import { FakeLocks } from './fake-locks'

const clients: Murmur[] = []

function client(options: Partial<ConstructorParameters<typeof Murmur>[0]> = {}): Murmur {
  const instance = new Murmur({ url: 'http://localhost/sse', EventSource: FakeEventSource, ...options })
  clients.push(instance)
  return instance
}

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms))

afterEach(() => {
  for (const instance of clients.splice(0)) instance.close()
  FakeEventSource.instances.length = 0
  vi.unstubAllGlobals()
  vi.restoreAllMocks()
  vi.useRealTimers()
})

/** Simulates task destruction and browser-owned lock release without a goodbye. */
function crash(client: Murmur, locks: FakeLocks, scope: string): void {
  const { sharing } = client as unknown as { sharing: {
    id: string
    closed: boolean
    watchdog?: ReturnType<typeof setTimeout>
    probe?: ReturnType<typeof setTimeout>
    wait?: AbortController
    bus: BroadcastChannel
    presencePulse?: ReturnType<typeof setInterval>
    interval?: ReturnType<typeof setInterval>
    leader?: { close(): void }
  } }
  sharing.closed = true
  clearTimeout(sharing.watchdog)
  clearTimeout(sharing.probe)
  clearInterval(sharing.presencePulse)
  clearInterval(sharing.interval)
  sharing.wait?.abort()
  sharing.leader?.close()
  sharing.bus.close()
  locks.discard(scope + ':tab:' + sharing.id)
  if (sharing.leader) locks.discard(scope)
}

it('prunes a crashed follower’s subscriptions and cursor', async () => {
  vi.stubGlobal('document', new EventTarget())
  const locks = new FakeLocks()
  vi.stubGlobal('navigator', { locks })
  const a = client({ shareAcrossTabs: { key: 'crash-follower' }, lifecycle: false })
  const b = client({ shareAcrossTabs: { key: 'crash-follower' }, lifecycle: false })
  const c = client({ shareAcrossTabs: { key: 'crash-follower' }, lifecycle: false })
  a.channel('news').listen('.update', vi.fn())
  b.channel('news').listen('.update', vi.fn())
  c.channel('news').listen('.update', vi.fn())
  c.channel('ghost-only').listen('.update', vi.fn())
  await vi.waitFor(() => {
    const active = FakeEventSource.instances.filter(source => !source.closed)
    expect(active).toHaveLength(1)
    expect(new URL(active[0]!.url).searchParams.get('topics')).toContain('ghost-only')
  })
  const source = FakeEventSource.instances.at(-1)!
  source.emit('update', { topic: 'news', data: 1 }, '3-0')
  await vi.waitFor(() => expect(c.stats().lastEventId).toBe('3-0'))
  await sleep(1100)
  crash(c, locks, 'murmur:v1:crash-follower')
  for (let i = 4; i <= 9; i++) source.emit('update', { topic: 'news', data: i }, i + '-0')
  await vi.waitFor(() => expect(b.stats().lastEventId).toBe('9-0'))
  await vi.waitFor(() => expect(a.stats().tabs).toBe(2), { timeout: 1800 })
  const count = FakeEventSource.instances.length
  a.close()
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(count + 1))
  const url = new URL(FakeEventSource.instances.at(-1)!.url)
  expect(url.searchParams.get('lastEventId')).toBe('9-0')
  expect(url.searchParams.get('topics')).toBe('news')
})

it('reports every authorization denial with its actual status', async () => {
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', { locks: new FakeLocks() })
  const auth = vi.fn().mockRejectedValue({ status: 451 })
  const a = client({ shareAcrossTabs: true, lifecycle: false, authorizer: auth })
  const b = client({ shareAcrossTabs: true, lifecycle: false, authorizer: auth })
  const deniedB = vi.fn()
  const unauthorizedB = vi.fn()
  b.on('unauthorized', unauthorizedB)
  b.private('orders').error(deniedB)
  await vi.waitFor(() => expect(deniedB).toHaveBeenCalledTimes(1))
  b.reauthorize('orders')
  await sleep(200)
  expect(deniedB.mock.calls).toEqual([[451], [451]])
  expect(unauthorizedB.mock.calls).toEqual([[451, 'orders'], [451, 'orders']])
  const deniedA = vi.fn()
  a.private('orders').error(deniedA)
  await sleep(50)
  a.reauthorize('orders')
  await vi.waitFor(() => expect(deniedA.mock.calls).toEqual([[451], [451]]))
})

it('suppresses historical presence transitions after a roster transfer', async () => {
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', { locks: new FakeLocks() })
  const options = {
    shareAcrossTabs: true, lifecycle: false as const,
    authorizer: async () => ({ token: 'jwt', expires_at: Math.floor(Date.now() / 1000) + 120 }),
  }
  const leader = client(options)
  const early = client(options)
  leader.presence('room').here(vi.fn())
  const earlyJoin = vi.fn()
  early.presence('room').here(vi.fn()).joining(earlyJoin)
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const source = FakeEventSource.instances[0]!
  source.dispatchEvent(new Event('open'))
  source.emit('murmur.connected', { connection_id: 'a'.repeat(32), protocol: 1, capabilities: ['presence'] }, '')
  source.emit('murmur.attached', {}, '1-0')
  source.emit('murmur.presence.members', { topic: 'presence-room', part: 0, position: '1-0', members: [{ id: 'alice' }] }, '')
  await vi.waitFor(() => expect(early.stats().lastEventId).toBe('1-0'))
  source.emit('murmur.presence.joined', { topic: 'presence-room', data: { id: 'carol' } }, '2-0')
  source.emit('murmur.presence.left', { topic: 'presence-room', data: { id: 'carol' } }, '3-0')
  await sleep(20)
  earlyJoin.mockClear()
  const late = client(options)
  const here = vi.fn()
  const joining = vi.fn()
  const leaving = vi.fn()
  late.presence('room').here(here).joining(joining).leaving(leaving)
  await vi.waitFor(() => expect(here).toHaveBeenCalledExactlyOnceWith([{ id: 'alice' }]))
  leader.close()
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(2))
  const next = FakeEventSource.instances[1]!
  next.dispatchEvent(new Event('open'))
  next.emit('murmur.connected', { connection_id: 'b'.repeat(32), protocol: 1, capabilities: ['presence'] }, '')
  next.emit('murmur.presence.joined', { topic: 'presence-room', data: { id: 'carol' } }, '2-0')
  next.emit('murmur.presence.left', { topic: 'presence-room', data: { id: 'carol' } }, '3-0')
  next.emit('murmur.attached', {}, '3-0')
  next.emit('murmur.presence.members', { topic: 'presence-room', part: 0, position: '3-0', members: [{ id: 'alice' }] }, '')
  await sleep(50)
  expect(joining).not.toHaveBeenCalled()
  expect(leaving).not.toHaveBeenCalled()
  expect(here).toHaveBeenCalledOnce()
})

it('relays application frames without broadcasting a full state for each event', async () => {
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', { locks: new FakeLocks() })
  const counts: Record<string, number> = {}
  const Channel = globalThis.BroadcastChannel
  vi.stubGlobal('BroadcastChannel', class extends Channel {
    override postMessage(data: any): void {
      counts[data.type] = (counts[data.type] ?? 0) + 1
      super.postMessage(data)
    }
  })
  const a = client({ shareAcrossTabs: { key: 'perf' }, lifecycle: false })
  const b = client({ shareAcrossTabs: { key: 'perf' }, lifecycle: false })
  a.channel('news').listen('.update', vi.fn())
  const got = vi.fn()
  b.channel('news').listen('.update', got)
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const source = FakeEventSource.instances[0]!
  await sleep(20)
  for (const key of Object.keys(counts)) counts[key] = 0
  for (let i = 1; i <= 100; i++) source.emit('update', { topic: 'news', data: i }, i + '-0')
  await vi.waitFor(() => expect(got).toHaveBeenCalledTimes(100))
  expect(counts.frame).toBe(100)
  expect(counts.state ?? 0).toBeLessThan(5)
})

it('sends one whisper even when the previous leader is awaiting revocation', async () => {
  const locks = new FakeLocks()
  let thaw: (() => void) | undefined
  locks.deferRevocation = revoke => { thaw = revoke }
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', { locks })
  const RealChannel = globalThis.BroadcastChannel
  const channels: BroadcastChannel[] = []
  let frozen = false
  let holdState = false
  vi.stubGlobal('BroadcastChannel', class extends RealChannel {
    public constructor(name: string) {
      super(name)
      channels.push(this)
      this.addEventListener('message', event => {
        if (frozen && this === channels[0] && ['leader', 'state', 'pulse'].includes(event.data.type)) event.stopImmediatePropagation()
      })
    }
    public override postMessage(message: Wire): void {
      if ((frozen && this === channels[0]) || (holdState && message.type === 'state')) return
      super.postMessage(message)
    }
  })
  const posts: string[] = []
  const streamFetch = vi.fn<typeof fetch>().mockImplementation(async (input) => {
    posts.push(String(input))
    return new Response(null, { status: 202 })
  })
  const authorizer = async () => ({ token: 'jwt', expires_at: Math.floor(Date.now() / 1000) + 120 })
  const base = { shareAcrossTabs: true, lifecycle: false as const, heartbeatTimeoutMs: 100, authorizer, streamFetch }
  const old = client(base)
  const next = client(base)
  const third = client({ ...base, heartbeatTimeoutMs: 5000 })
  old.private('chat')
  next.private('chat')
  const sender = third.private('chat')
  const disconnected = vi.fn()
  third.on('disconnected', disconnected)
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const first = FakeEventSource.instances[0]!
  first.dispatchEvent(new Event('open'))
  first.emit('murmur.connected', { connection_id: 'a'.repeat(32), protocol: 1, capabilities: ['whisper'], control: 'c1' }, '')
  first.emit('murmur.attached', {}, '1-0')
  await sleep(50)
  const keepAlive = setInterval(() => first.emit('murmur.heartbeat', {}, ''), 20)
  holdState = true
  frozen = true
  await vi.waitFor(() => expect(FakeEventSource.instances.length).toBeGreaterThanOrEqual(2))
  clearInterval(keepAlive)
  expect(disconnected).toHaveBeenCalledOnce()
  expect(third.stats().connected).toBe(false)
  holdState = false
  const second = FakeEventSource.instances.filter(s => !s.closed).at(-1)!
  second.dispatchEvent(new Event('open'))
  second.emit('murmur.connected', { connection_id: 'b'.repeat(32), protocol: 1, capabilities: ['whisper'], control: 'c2' }, '')
  second.emit('murmur.attached', {}, '1-0')
  await vi.waitFor(() => expect(third.socketId()).toBe('b'.repeat(32)))
  posts.length = 0
  const result = await sender.whisper('typing', 1)
  await sleep(50)
  expect(result).toBe(true)
  expect(posts).toHaveLength(1)
  frozen = false
  thaw?.()
})

it('delivers already-known attachment and denial after the leader tab joins', async () => {
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', { locks: new FakeLocks() })
  const auth = vi.fn().mockImplementation(async (channels: string[]) =>
    channels.includes('private-denied') ? [] : { token: 'jwt', expires_at: Math.floor(Date.now() / 1000) + 120 })
  const a = client({ shareAcrossTabs: true, lifecycle: false, authorizer: auth })
  const b = client({ shareAcrossTabs: true, lifecycle: false, authorizer: auth })
  a.channel('keep')
  b.channel('news')
  const bDenied = vi.fn()
  b.private('denied').error(bDenied)
  await vi.waitFor(() => expect(bDenied).toHaveBeenCalled())
  await vi.waitFor(() => expect(FakeEventSource.instances.length).toBeGreaterThanOrEqual(1))
  const source = FakeEventSource.instances.at(-1)!
  source.dispatchEvent(new Event('open'))
  source.emit('murmur.connected', { connection_id: 'a'.repeat(32), protocol: 1 }, '')
  source.emit('murmur.attached', {}, '1-0')
  await sleep(30)
  const attached = vi.fn()
  const denied = vi.fn()
  a.channel('news').onAttached(attached)
  a.private('denied').error(denied)
  await sleep(100)
  expect(attached).toHaveBeenCalledOnce()
  expect(denied).toHaveBeenCalledOnce()
  const fAttached = vi.fn()
  const fDenied = vi.fn()
  const c = client({ shareAcrossTabs: true, lifecycle: false, authorizer: auth })
  c.channel('news').onAttached(fAttached)
  c.private('denied').error(fDenied)
  await vi.waitFor(() => {
    expect(fAttached).toHaveBeenCalledOnce()
    expect(fDenied).toHaveBeenCalledOnce()
  })
})

it('excludes a crashed leader’s cursor and topics from takeover', async () => {
  vi.stubGlobal('document', new EventTarget())
  const locks = new FakeLocks()
  vi.stubGlobal('navigator', { locks })
  const l = client({ shareAcrossTabs: { key: 'crash-leader' }, lifecycle: false })
  const b = client({ shareAcrossTabs: { key: 'crash-leader' }, lifecycle: false })
  l.channel('news').listen('.update', vi.fn())
  b.channel('news').listen('.update', vi.fn())
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const source = FakeEventSource.instances[0]!
  source.emit('update', { topic: 'news', data: 1 }, '2-0')
  await vi.waitFor(() => expect(l.stats().lastEventId).toBe('2-0'))
  l.channel('leader-only').listen('.update', vi.fn())
  await sleep(20)
  for (let i = 3; i <= 9; i++) FakeEventSource.instances.at(-1)!.emit('update', { topic: 'news', data: i }, i + '-0')
  await vi.waitFor(() => expect(b.stats().lastEventId).toBe('9-0'))
  await sleep(1200)
  const count = FakeEventSource.instances.length
  crash(l, locks, 'murmur:v1:crash-leader')
  await vi.waitFor(() => expect(FakeEventSource.instances.length).toBe(count + 1))
  const url = new URL(FakeEventSource.instances.at(-1)!.url)
  expect(url.searchParams.get('lastEventId')).toBe('9-0')
  expect(url.searchParams.get('topics')).toBe('news')
})

it('carries denials across takeover without repeating authorization or callbacks', async () => {
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', { locks: new FakeLocks() })
  const auth = vi.fn().mockResolvedValue([])
  const a = client({ shareAcrossTabs: true, lifecycle: false, authorizer: auth })
  const b = client({ shareAcrossTabs: true, lifecycle: false, authorizer: auth })
  const c = client({ shareAcrossTabs: true, lifecycle: false, authorizer: auth })
  a.channel('news')
  const deniedC = vi.fn()
  b.channel('news')
  c.private('orders').error(deniedC)
  await vi.waitFor(() => expect(deniedC).toHaveBeenCalledTimes(1))
  a.close()
  await sleep(400)
  expect(deniedC).toHaveBeenCalledOnce()
  expect(auth).toHaveBeenCalledOnce()
})

it('releases leadership on document freeze so a waiter takes over', async () => {
  const page = new EventTarget()
  vi.stubGlobal('document', page)
  vi.stubGlobal('navigator', { locks: new FakeLocks() })
  const options = { shareAcrossTabs: true, heartbeatTimeoutMs: false as const }
  const first = client(options)
  vi.stubGlobal('document', new EventTarget())
  const next = client(options)
  first.channel('news')
  next.channel('news')
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  page.dispatchEvent(new Event('freeze'))
  await vi.waitFor(() => expect(next.stats().sharing).toBe('leader'))
  expect(FakeEventSource.instances[0]!.closed).toBe(true)
})

/** Captures relay messages while preserving real BroadcastChannel delivery. */
function observeBus(outbound?: (data: Wire) => boolean): Wire[] {
  const messages: Wire[] = []
  const Base = globalThis.BroadcastChannel
  vi.stubGlobal('BroadcastChannel', class extends Base {
    public override postMessage(message: Wire): void {
      messages.push(message)
      if (outbound?.(message) !== false) super.postMessage(message)
    }
  })
  return messages
}

type Wire = Record<string, unknown>

function ports(): void {
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', { locks: new FakeLocks() })
}

it('probes a slow leader and leaves it in charge when it responds during grace', async () => {
  ports()
  let leader: unknown
  let silence = false
  const traffic = observeBus(message => {
    if (message.type === 'leader') leader ??= message.from
    if (message.type === 'probe') setTimeout(() => { silence = false }, 40)
    return !(silence && message.from === leader)
  })
  const options = { shareAcrossTabs: { key: 'probe' }, lifecycle: false as const, heartbeatTimeoutMs: 100 }
  const a = client(options)
  const b = client(options)
  a.channel('news')
  b.channel('news')
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  silence = true
  await vi.waitFor(() => expect(traffic.some(message => message.type === 'probe')).toBe(true))
  await sleep(400)
  expect(new Set(traffic.filter(message => message.type === 'leader').map(message => message.epoch)).size).toBe(1)
  expect(a.stats().sharing).toBe('leader')
})

it('elects exactly one replacement when two followers lose the same silent leader', async () => {
  ports()
  let silence = false
  let old: unknown
  const traffic = observeBus(message => {
    if (message.type === 'leader') old ??= message.from
    return !(silence && message.from === old)
  })
  let allocated = 0
  vi.stubGlobal('crypto', {
    getRandomValues(bytes: Uint8Array) {
      const value = ++allocated * 250
      bytes[6] = value >> 8
      bytes[7] = value & 255
      return bytes
    },
  })
  const options = { shareAcrossTabs: { key: 'double' }, lifecycle: false as const, heartbeatTimeoutMs: 100 }
  const a = client(options)
  const b = client(options)
  const c = client(options)
  for (const tab of [a, b, c]) tab.channel('news')
  await vi.waitFor(() => expect(a.stats().tabs).toBe(3))
  silence = true
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(2))
  await sleep(400)
  expect(new Set(traffic.filter(message => message.type === 'leader').map(message => message.epoch)).size).toBe(2)
  expect([b.stats().sharing, c.stats().sharing].sort()).toEqual(['follower', 'leader'])
})

it('uses an ordinary stream if the browser rejects lock access', async () => {
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', {
    locks: { request: () => Promise.reject(new DOMException('Denied', 'SecurityError')) },
  })
  const browser = client({ shareAcrossTabs: true, lifecycle: false })
  browser.channel('news')
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  expect(browser.stats().sharing).toBe('unsupported')
})

it('recovers a cached tab from its cursor and orders a frame sent during recovery', async () => {
  ports()
  const pageHooks: EventListener[] = []
  vi.stubGlobal('addEventListener', (name: string, listener: EventListener) => {
    if (name === 'pagehide' || name === 'pageshow') pageHooks.push(listener)
  })
  vi.stubGlobal('removeEventListener', () => {})
  let deferred: Wire | undefined
  const RealChannel = globalThis.BroadcastChannel
  const traffic = observeBus(message => {
    if (message.type !== 'recover') return true
    deferred = message
    return false
  })
  const options = { shareAcrossTabs: { key: 'recover' } }
  const a = client(options)
  const b = client(options)
  const receive = vi.fn()
  a.channel('news').listen('.update', vi.fn())
  b.channel('news').listen('.update', receive)
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const source = FakeEventSource.instances[0]!
  source.dispatchEvent(new Event('open'))
  source.emit('murmur.attached', {}, '1-0')
  await vi.waitFor(() => expect(b.stats().lastEventId).toBe('1-0'))
  pageHooks[2]!(Object.assign(new Event('pagehide'), { persisted: true }))
  source.emit('update', { topic: 'news', data: 2 }, '2-0')
  pageHooks[3]!(Object.assign(new Event('pageshow'), { persisted: true }))
  await vi.waitFor(() => expect(deferred?.type).toBe('recover'))
  source.emit('update', { topic: 'news', data: 3 }, '3-0')
  await sleep(25)
  expect(receive).not.toHaveBeenCalled()
  const inject = new RealChannel('murmur:v1:recover')
  try {
    inject.postMessage(deferred)
    await vi.waitFor(() => expect(receive.mock.calls).toEqual([[2], [3]]))
    expect(traffic.filter(message => message.type === 'recovered')).toHaveLength(1)
    expect(FakeEventSource.instances).toHaveLength(1)
  } finally {
    inject.close()
  }
})

it.each([
  { limit: 'frame count', count: 260, payload: 0 },
  { limit: 'byte budget', count: 6, payload: 100_000 },
])('signals a local gap when recovery exceeds the $limit', async ({ count, payload }) => {
  ports()
  const pageHooks: EventListener[] = []
  vi.stubGlobal('addEventListener', (name: string, listener: EventListener) => {
    if (name === 'pagehide' || name === 'pageshow') pageHooks.push(listener)
  })
  vi.stubGlobal('removeEventListener', () => {})
  const options = { shareAcrossTabs: { key: 'gap' } }
  const a = client(options)
  const b = client(options)
  const leadGap = vi.fn()
  const followGap = vi.fn()
  a.on('gap', leadGap)
  b.on('gap', followGap)
  a.channel('news').listen('.update', vi.fn())
  b.channel('news').listen('.update', vi.fn())
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const source = FakeEventSource.instances[0]!
  source.dispatchEvent(new Event('open'))
  source.emit('murmur.attached', {}, '1-0')
  await vi.waitFor(() => expect(b.stats().lastEventId).toBe('1-0'))
  pageHooks[2]!(Object.assign(new Event('pagehide'), { persisted: true }))
  for (let i = 2; i <= count; i++) source.emit('update', { topic: 'news', data: 'x'.repeat(payload) }, i + '-0')
  pageHooks[3]!(Object.assign(new Event('pageshow'), { persisted: true }))
  await vi.waitFor(() => expect(followGap).toHaveBeenCalledOnce())
  expect(leadGap).not.toHaveBeenCalled()
  expect(b.stats().lastEventId).toBe(count + '-0')
  expect(FakeEventSource.instances).toHaveLength(1)
})

it('takes over from the oldest live cursor when a follower trails the successor', async () => {
  ports()
  const options = { shareAcrossTabs: { key: 'oldest' }, lifecycle: false as const }
  let receiving = true
  const Base = globalThis.BroadcastChannel
  let opened = 0
  vi.stubGlobal('BroadcastChannel', class extends Base {
    public constructor(name: string) {
      super(name)
      const index = opened++
      this.addEventListener('message', event => {
        if (index === 2 && !receiving && event.data.type === 'frame') event.stopImmediatePropagation()
      })
    }
  })
  const a = client(options)
  const b = client(options)
  const c = client(options)
  const got = vi.fn()
  a.channel('news').listen('.update', vi.fn())
  b.channel('news').listen('.update', vi.fn())
  c.channel('news').listen('.update', got)
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const source = FakeEventSource.instances[0]!
  source.emit('update', { topic: 'news', data: 1 }, '1-0')
  await vi.waitFor(() => expect(c.stats().lastEventId).toBe('1-0'))
  receiving = false
  source.emit('update', { topic: 'news', data: 2 }, '2-0')
  await vi.waitFor(() => expect(b.stats().lastEventId).toBe('2-0'))
  a.close()
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(2))
  const next = FakeEventSource.instances[1]!
  expect(new URL(next.url).searchParams.get('lastEventId')).toBe('1-0')
  receiving = true
  next.emit('update', { topic: 'news', data: 2 }, '2-0')
  await vi.waitFor(() => expect(got.mock.calls).toEqual([[1], [2]]))
})

it('uses the announced heartbeat in the follower deadline and relays numbered and unnumbered heartbeats', async () => {
  ports()
  const traffic = observeBus()
  const options = { shareAcrossTabs: true, lifecycle: false as const }
  const a = client(options)
  const b = client(options)
  a.channel('news')
  b.channel('news')
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const source = FakeEventSource.instances[0]!
  const deadline = vi.spyOn(globalThis, 'setTimeout')
  source.dispatchEvent(new Event('open'))
  source.emit('murmur.connected', { protocol: 1, connection_id: 'a'.repeat(32), heartbeat: 0.75 }, '')
  deadline.mockClear()
  await vi.waitFor(() => expect(b.socketId()).toBe('a'.repeat(32)))
  expect(deadline.mock.calls.some(([, delay]) => delay === 6500)).toBe(true)
  source.emit('murmur.attached', {}, '1-0')
  source.emit('murmur.heartbeat', {}, '')
  source.emit('murmur.heartbeat', {}, '2-0')
  await vi.waitFor(() => expect(b.stats().lastEventId).toBe('2-0'))
  expect(traffic.filter(message => message.type === 'frame' &&
    (message.value as { event: string }).event === 'murmur.heartbeat')).toHaveLength(2)
})

it('ignores another sender’s frames and refuses unjoined topics and invalid whisper names', async () => {
  ports()
  const RealChannel = globalThis.BroadcastChannel
  const traffic = observeBus()
  const fetch = vi.fn<typeof globalThis.fetch>().mockImplementation(async () => new Response(null, { status: 202 }))
  const options = {
    shareAcrossTabs: { key: 'guard' }, lifecycle: false as const, streamFetch: fetch,
    authorizer: async () => ({ token: 'jwt', expires_at: Math.floor(Date.now() / 1000) + 120 }),
  }
  const a = client(options)
  const b = client(options)
  const got = vi.fn()
  a.private('leader-only')
  const leaderWhisper = vi.fn()
  const leaderChat = a.private('chat').listenForWhisper('typing', leaderWhisper)
  b.private('chat').listen('.update', got)
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const source = FakeEventSource.instances[0]!
  source.dispatchEvent(new Event('open'))
  source.emit('murmur.connected', { protocol: 1, connection_id: 'a'.repeat(32), capabilities: ['whisper'], control: 'credential' }, '')
  source.emit('murmur.attached', {}, '1-0')
  await vi.waitFor(() => expect(b.socketId()).toBe('a'.repeat(32)))
  const elected = traffic.find(message => message.type === 'leader')!
  const peer = traffic.find(message => message.type === 'peer' && message.from !== elected.from)!
  const base = { v: 1, from: peer.from, epoch: elected.epoch }
  const inject = new RealChannel('murmur:v1:guard')
  try {
    inject.postMessage({ ...base, type: 'peer', value: { hidden: false, topics: [{ key: 'arbitrary:other', events: [] }] } })
    inject.postMessage({ ...base, from: 'f'.repeat(16), type: 'frame', value: { event: 'update', data: '{"topic":"private-chat","data":99}', id: '9-0' } })
    inject.postMessage({ ...base, from: elected.from, epoch: Number(elected.epoch) - 1, type: 'frame',
      value: { event: 'update', data: '{"topic":"private-chat","data":99}', id: '9-0' } })
    inject.postMessage({ ...base, type: 'whisper', to: elected.from, key: 'private:leader-only', event: 'client-typing', request: 100, data: 1 })
    inject.postMessage({ ...base, type: 'whisper', to: elected.from, key: 'private:chat', event: 'typing', request: 101, data: 2 })
    inject.postMessage({ ...base, type: 'whisper', to: 'e'.repeat(16), key: 'private:chat', event: 'client-typing', request: 102, data: 3 })
    inject.postMessage({ ...base, type: 'leader', from: 'e'.repeat(16), epoch: Number(elected.epoch) - 1 })
    await sleep(40)
    expect(fetch).not.toHaveBeenCalled()
    expect(FakeEventSource.instances).toHaveLength(1)
    expect(got).not.toHaveBeenCalled()
    source.emit('update', { topic: 'private-chat', data: 4 }, '2-0')
    await vi.waitFor(() => expect(got).toHaveBeenCalledExactlyOnceWith(4))
    expect(await leaderChat.whisper('typing', 3)).toBe(true)
    expect(leaderWhisper).not.toHaveBeenCalled()
    expect(fetch).toHaveBeenCalledOnce()
  } finally {
    inject.close()
  }
})

it('resolves a pending follower whisper as false when its leader departs', async () => {
  ports()
  const fetch = vi.fn<typeof globalThis.fetch>().mockImplementation(() => new Promise(() => {}))
  const options = {
    shareAcrossTabs: true, lifecycle: false as const, streamFetch: fetch, subscriptionTimeoutMs: 2500,
    authorizer: async () => ({ token: 'jwt', expires_at: Math.floor(Date.now() / 1000) + 120 }),
  }
  const a = client(options)
  const b = client(options)
  a.private('chat')
  const chat = b.private('chat')
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const source = FakeEventSource.instances[0]!
  source.dispatchEvent(new Event('open'))
  source.emit('murmur.connected', { protocol: 1, connection_id: 'a'.repeat(32), capabilities: ['whisper'], control: 'credential' }, '')
  source.emit('murmur.attached', {}, '1-0')
  await vi.waitFor(() => expect(b.socketId()).toBe('a'.repeat(32)))
  const done = vi.fn()
  const pending = chat.whisper('typing', 1).then(done)
  await vi.waitFor(() => expect(fetch).toHaveBeenCalledOnce())
  a.close()
  await vi.waitFor(() => expect(done).toHaveBeenCalledExactlyOnceWith(false))
  await pending
})

it('drops a departing follower’s topics from the union', async () => {
  ports()
  const options = { shareAcrossTabs: true, lifecycle: false as const }
  const a = client(options)
  const b = client(options)
  a.channel('news')
  b.channel('follower-topic')
  await vi.waitFor(() => expect(new URL(FakeEventSource.instances.at(-1)!.url).searchParams.get('topics')).toContain('follower-topic'))
  const previous = FakeEventSource.instances.at(-1)!
  b.close()
  await vi.waitFor(() => {
    expect(previous.closed).toBe(true)
    expect(a.stats().tabs).toBe(1)
    expect(new URL(FakeEventSource.instances.at(-1)!.url).searchParams.get('topics')).toBe('news')
  }, { timeout: 250 })
})

it('delivers Echo subscribed and error callbacks when the leader joins channels held by a follower', async () => {
  ports()
  const authorizer = async (topics: string[]) => [{
    token: 'jwt', expires_at: Math.floor(Date.now() / 1000) + 120,
    channels: topics.filter(topic => topic !== 'private-denied'),
  }]
  const options = {
    url: 'http://localhost/sse', EventSource: FakeEventSource,
    shareAcrossTabs: true, lifecycle: false as const, authorizer,
  }
  const echo = new Echo<'function'>({ broadcaster: MurmurConnector, ...options })
  try {
    const b = client(options)
    const accepted = vi.fn()
    const declined = vi.fn()
    b.private('held').onAttached(accepted)
    b.private('denied').error(declined)
    await vi.waitFor(() => expect(declined).toHaveBeenCalledOnce())
    await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
    const source = FakeEventSource.instances[0]!
    source.dispatchEvent(new Event('open'))
    source.emit('murmur.connected', { protocol: 1, connection_id: 'a'.repeat(32) }, '')
    source.emit('murmur.attached', {}, '1-0')
    await vi.waitFor(() => expect(accepted).toHaveBeenCalledOnce())
    const attached = vi.fn()
    const denied = vi.fn()
    echo.private('held').subscribed(attached)
    echo.private('denied').error(denied)
    await vi.waitFor(() => {
      expect(attached).toHaveBeenCalledOnce()
      expect(denied).toHaveBeenCalledOnce()
    })
    expect(b.stats().sharing).toBe('follower')
  } finally {
    echo.disconnect()
  }
})

it('re-arms a thawing follower before it can probe a healthy leader', async () => {
  const aPage = new EventTarget()
  const bPage = new EventTarget()
  vi.stubGlobal('navigator', { locks: new FakeLocks() })
  vi.stubGlobal('document', aPage)
  const traffic = observeBus()
  const options = { shareAcrossTabs: true, heartbeatTimeoutMs: 100 }
  const a = client(options)
  vi.stubGlobal('document', bPage)
  const b = client(options)
  a.channel('news')
  b.channel('news')
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  bPage.dispatchEvent(new Event('freeze'))
  await sleep(450)
  bPage.dispatchEvent(new Event('resume'))
  await vi.waitFor(() => expect(a.stats().tabs).toBe(2))
  await sleep(400)
  expect(new Set(traffic.filter(message => message.type === 'leader').map(message => message.epoch)).size).toBe(1)
  expect(FakeEventSource.instances).toHaveLength(1)
})

it('signals a local gap when a cached tab’s topic left the shared subscription union', async () => {
  ports()
  const pageHooks: EventListener[] = []
  vi.stubGlobal('addEventListener', (name: string, listener: EventListener) => {
    if (name === 'pagehide' || name === 'pageshow') pageHooks.push(listener)
  })
  vi.stubGlobal('removeEventListener', () => {})
  const options = { shareAcrossTabs: { key: 'coverage' } }
  const a = client(options)
  const b = client(options)
  const groupGap = vi.fn()
  const peerGap = vi.fn()
  a.on('gap', groupGap)
  b.on('gap', peerGap)
  a.channel('news')
  b.channel('tab-only')
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const first = FakeEventSource.instances[0]!
  first.dispatchEvent(new Event('open'))
  first.emit('murmur.attached', {}, '1-0')
  await vi.waitFor(() => expect(b.stats().lastEventId).toBe('1-0'))
  pageHooks[2]!(Object.assign(new Event('pagehide'), { persisted: true }))
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(2))
  expect(new URL(FakeEventSource.instances[1]!.url).searchParams.get('topics')).toBe('news')
  pageHooks[3]!(Object.assign(new Event('pageshow'), { persisted: true }))
  await vi.waitFor(() => expect(peerGap).toHaveBeenCalledOnce())
  expect(groupGap).not.toHaveBeenCalled()
})

it('expires an absent peer by lease when lock enumeration is unavailable', async () => {
  const locks = new FakeLocks()
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', { locks: { request: locks.request.bind(locks) } })
  const options = { shareAcrossTabs: { key: 'lease' }, lifecycle: false as const }
  const a = client(options)
  const b = client(options)
  a.channel('news')
  b.channel('other')
  await vi.waitFor(() => expect(a.stats().tabs).toBe(2))
  crash(b, locks, 'murmur:v1:lease')
  const afterExpiry = Date.now() + 9000
  vi.spyOn(Date, 'now').mockReturnValue(afterExpiry)
  await vi.waitFor(() => expect(a.stats().tabs).toBe(1), { timeout: 1600 })
})

it('refreshes the leader’s advertised cursor without sending a peer update per event', async () => {
  ports()
  const traffic = observeBus()
  const options = { shareAcrossTabs: true, lifecycle: false as const }
  const a = client(options)
  const b = client(options)
  a.channel('news').listen('.update', vi.fn())
  b.channel('news').listen('.update', vi.fn())
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const elected = traffic.find(message => message.type === 'leader')!
  const peerUpdates = traffic.filter(message => message.type === 'peer' && message.from === elected.from).length
  const source = FakeEventSource.instances[0]!
  for (let i = 1; i <= 100; i++) source.emit('update', { topic: 'news', data: i }, i + '-0')
  await vi.waitFor(() => {
    expect(traffic.some(message => message.type === 'peer' && message.from === elected.from &&
      (message.value as { cursor?: string }).cursor === '100-0')).toBe(true)
  }, { timeout: 1500 })
  expect(traffic.filter(message => message.type === 'peer' && message.from === elected.from).length - peerUpdates).toBeLessThan(3)
})

it.each([10, 75, 175])('discovers the replacement after reloading %i ms into takeover', async delay => {
  ports()
  const traffic = observeBus()
  const options = { shareAcrossTabs: true, lifecycle: false as const, heartbeatTimeoutMs: 200 }
  const a = client(options)
  const b = client(options)
  a.channel('news')
  b.channel('news')
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  a.close()
  await vi.waitFor(() => expect(b.stats().sharing).toBe('leader'), { interval: 2 })
  await sleep(delay)
  const reload = client(options)
  reload.channel('news')
  await sleep(850)
  expect(new Set(traffic.filter(message => message.type === 'leader').map(message => message.epoch)).size).toBe(2)
  expect(FakeEventSource.instances).toHaveLength(2)
})

it.each([false, true])('keeps reauthorization requested during takeover (successor %s)', async successor => {
  ports()
  const auth = vi.fn().mockResolvedValue([])
  const options = { shareAcrossTabs: true, lifecycle: false as const, authorizer: auth }
  const a = client(options)
  const b = client(options)
  const c = client(options)
  a.channel('news')
  b.channel('news')
  const denied = vi.fn()
  c.private('orders').error(denied)
  await vi.waitFor(() => expect(denied).toHaveBeenCalledOnce())
  a.close()
  if (successor) b.reauthorize('orders')
  else c.reauthorize('orders')
  await vi.waitFor(() => expect(denied).toHaveBeenCalledTimes(2))
  expect(auth).toHaveBeenCalledTimes(2)
})

it('rediscovers leadership after freezing and immediately resuming', async () => {
  const page = new EventTarget()
  vi.stubGlobal('navigator', { locks: new FakeLocks() })
  vi.stubGlobal('document', page)
  const traffic = observeBus()
  const options = { shareAcrossTabs: true, heartbeatTimeoutMs: 200 }
  const a = client(options)
  vi.stubGlobal('document', new EventTarget())
  const b = client(options)
  a.channel('news')
  b.channel('news')
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  page.dispatchEvent(new Event('freeze'))
  await vi.waitFor(() => expect(b.stats().sharing).toBe('leader'), { interval: 2 })
  await sleep(10)
  page.dispatchEvent(new Event('resume'))
  await sleep(850)
  expect(new Set(traffic.filter(message => message.type === 'leader').map(message => message.epoch)).size).toBe(2)
  expect(FakeEventSource.instances).toHaveLength(2)
})

it('keeps a throttled hidden follower for 90 seconds then signals a gap on return', async () => {
  const locks = new FakeLocks()
  vi.stubGlobal('navigator', { locks: { request: locks.request.bind(locks) } })
  vi.useFakeTimers({ toFake: ['Date'] })
  const start = Date.now()
  let muted = false
  let elected: unknown
  observeBus(message => {
    if (message.type === 'leader') elected ??= message.from
    return !(muted && message.type === 'peer' && message.from !== elected)
  })
  vi.stubGlobal('document', new EventTarget())
  const a = client({ shareAcrossTabs: true })
  vi.stubGlobal('document', Object.assign(new EventTarget(), { hidden: true }))
  const b = client({ shareAcrossTabs: true })
  const gap = vi.fn()
  const received = vi.fn()
  b.on('gap', gap)
  a.channel('news').listen('.update', vi.fn())
  b.channel('tab-view').listen('.update', received)
  await vi.waitFor(() => expect(a.stats().tabs).toBe(2))
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  FakeEventSource.instances[0]!.emit('murmur.attached', {}, '1-0')
  await vi.waitFor(() => expect(b.stats().lastEventId).toBe('1-0'))
  muted = true
  vi.setSystemTime(start + 60_000)
  await sleep(1100)
  expect(a.stats().tabs).toBe(2)
  vi.setSystemTime(start + 91_000)
  await vi.waitFor(() => expect(a.stats().tabs).toBe(1), { timeout: 1600 })
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(2))
  FakeEventSource.instances[1]!.emit('update', { topic: 'news', data: 2 }, '2-0')
  await vi.waitFor(() => expect(b.stats().lastEventId).toBe('2-0'))
  muted = false
  await vi.waitFor(() => expect(gap).toHaveBeenCalledOnce(), { timeout: 1600 })
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(3))
  FakeEventSource.instances[2]!.emit('update', { topic: 'tab-view', data: 3 }, '3-0')
  await vi.waitFor(() => expect(received).toHaveBeenCalledExactlyOnceWith(3))
})

it('drops a transition older than the transferred roster position even when the tab cursor is behind', async () => {
  ports()
  const options = {
    shareAcrossTabs: true, lifecycle: false as const,
    authorizer: async () => ({ token: 'jwt', expires_at: Math.floor(Date.now() / 1000) + 120 }),
  }
  const a = client(options)
  a.presence('room')
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const source = FakeEventSource.instances[0]!
  source.dispatchEvent(new Event('open'))
  source.emit('murmur.connected', { connection_id: 'a'.repeat(32), protocol: 1, capabilities: ['presence'] }, '')
  source.emit('murmur.attached', {}, '1-0')
  source.emit('murmur.presence.members', { topic: 'presence-room', part: 0, position: '5-0', members: [{ id: 'alice' }] }, '')
  const b = client(options)
  const here = vi.fn()
  const joining = vi.fn()
  b.presence('room').here(here).joining(joining)
  await vi.waitFor(() => expect(here).toHaveBeenCalledOnce())
  expect(b.stats().lastEventId).toBe('1-0')
  source.emit('murmur.presence.joined', { topic: 'presence-room', data: { id: 'carol' } }, '2-0')
  await vi.waitFor(() => expect(b.stats().lastEventId).toBe('2-0'))
  expect(joining).not.toHaveBeenCalled()
})

it('does not resend identical state on idle leader pulses', async () => {
  ports()
  const traffic = observeBus()
  const options = { shareAcrossTabs: true, lifecycle: false as const, heartbeatTimeoutMs: 200 }
  const a = client(options)
  const b = client(options)
  a.channel('news')
  b.channel('news')
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  await sleep(100)
  const states = traffic.filter(message => message.type === 'state').length
  const pulses = traffic.filter(message => message.type === 'pulse').length
  await sleep(250)
  expect(traffic.filter(message => message.type === 'pulse').length).toBeGreaterThan(pulses)
  expect(traffic.filter(message => message.type === 'state')).toHaveLength(states)
})

it.each(['state', 'frame'])('discovers an active leader from a broadcast %s when it missed the announcement', async kind => {
  ports()
  let drop = false
  observeBus(message => !drop || (
    message.type !== 'leader' && (message.type !== 'state' || (kind === 'state' && message.to === undefined))
  ))
  const options = { shareAcrossTabs: true, lifecycle: false as const, heartbeatTimeoutMs: 300 }
  const a = client(options)
  a.channel('news').listen('.update', vi.fn())
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  drop = true
  const b = client(options)
  const received = vi.fn()
  b.channel('news').listen('.update', received)
  await vi.waitFor(() => expect(a.stats().tabs).toBe(2))
  const source = FakeEventSource.instances[0]!
  source.dispatchEvent(new Event('open'))
  if (kind === 'state') {
    source.emit('murmur.connected', { connection_id: 'a'.repeat(32), protocol: 1 }, '')
    await vi.waitFor(() => expect(b.socketId()).toBe('a'.repeat(32)))
  }
  source.emit('update', { topic: 'news', data: 1 }, '1-0')
  await vi.waitFor(() => expect(received).toHaveBeenCalledExactlyOnceWith(1))
  expect(FakeEventSource.instances).toHaveLength(1)
})
