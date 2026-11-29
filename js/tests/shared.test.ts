import { afterEach, expect, it, vi } from 'vitest'
import { Murmur } from '../src/client'
import { FakeEventSource } from './fake-event-source'
import { FakeLocks } from './fake-locks'

const clients: Murmur[] = []

function client(options: Partial<ConstructorParameters<typeof Murmur>[0]> = {}): Murmur {
  const instance = new Murmur({
    url: 'http://localhost/sse', EventSource: FakeEventSource, ...options,
  })
  clients.push(instance)
  return instance
}

afterEach(() => {
  for (const instance of clients.splice(0)) instance.close()
  FakeEventSource.instances.length = 0
  vi.unstubAllGlobals()
})

it('does not access browser coordination APIs with sharing off', () => {
  vi.stubGlobal('navigator', { get locks() { throw new Error('unexpected locks access') } })
  vi.stubGlobal('BroadcastChannel', class { constructor() { throw new Error('unexpected channel') } })
  expect(client().stats().sharing).toBe('off')
})

it('falls back to an ordinary connection outside a document', async () => {
  vi.stubGlobal('document', undefined)
  const instance = client({ shareAcrossTabs: true })
  instance.channel('news')
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  expect(instance.stats().sharing).toBe('unsupported')
})

it('delivers a marked event to a standalone client without exposing its marker', async () => {
  const receive = vi.fn()
  client().channel('news').listen('.update', receive)
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  FakeEventSource.instances[0]!.emit('update', { topic: 'news', data: 'payload', except_tab: '0123456789abcdef' }, '1-1')
  expect(receive).toHaveBeenCalledExactlyOnceWith('payload')
})

it('elects one leader, filters frames per tab and takes over after close', async () => {
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', { locks: new FakeLocks() })
  const first = client({ shareAcrossTabs: true, lifecycle: false })
  const second = client({ shareAcrossTabs: true, lifecycle: false })
  const one = vi.fn()
  const two = vi.fn()
  first.channel('news').listen('.update', one)
  second.channel('news').listen('.update', two)
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  expect(first.stats().sharing).toBe('leader')
  expect(second.stats().sharing).toBe('follower')
  const source = FakeEventSource.instances[0]!
  const id = 'a'.repeat(32)
  source.dispatchEvent(new Event('open'))
  source.emit('murmur.connected', { connection_id: id, capabilities: ['tab-exclusion'], protocol: 1 }, '')
  await vi.waitFor(() => expect(second.socketId()).toMatch(new RegExp('^' + id + '\\.[a-f0-9]{16}$')))
  source.emit('update', { topic: 'news', data: 1, except_tab: first.socketId()?.split('.')[1] }, '5-1')
  await vi.waitFor(() => expect(two).toHaveBeenCalledExactlyOnceWith(1))
  expect(one).not.toHaveBeenCalled()
  source.emit('update', { topic: 'news', data: 2, except_tab: second.socketId()?.split('.')[1] }, '6-0')
  await vi.waitFor(() => expect(second.stats().lastEventId).toBe('6-0'))
  expect(one).toHaveBeenCalledExactlyOnceWith(2)
  expect(two).toHaveBeenCalledExactlyOnceWith(1)
  first.close()
  expect(first.socketId()).toBeUndefined()
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(2))
  expect(source.closed).toBe(true)
  expect(second.stats().sharing).toBe('leader')
  expect(second.socketId()).toBeUndefined()
  const replacement = FakeEventSource.instances[1]!
  const nextId = 'b'.repeat(32)
  replacement.dispatchEvent(new Event('open'))
  expect(second.socketId()).toBeUndefined()
  replacement.emit('murmur.connected', { connection_id: nextId, protocol: 1 }, '')
  expect(second.socketId()).toBe(nextId)
  expect(new URL(FakeEventSource.instances[1]!.url).searchParams.get('lastEventId')).toBe('6-0')
})

it('keeps both tab socket IDs during reconnect and drops their suffixes on downgrade', async () => {
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', { locks: new FakeLocks() })
  const options = { shareAcrossTabs: true, lifecycle: false as const, retryMs: 10, retryJitter: 0 }
  const leader = client(options)
  const follower = client(options)
  leader.channel('news')
  follower.channel('news')
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const source = FakeEventSource.instances[0]!
  const id = 'a'.repeat(32)
  source.dispatchEvent(new Event('open'))
  source.emit('murmur.connected', { connection_id: id, capabilities: ['tab-exclusion'], protocol: 1 }, '')
  await vi.waitFor(() => expect(follower.socketId()).toMatch(/^[a-f0-9]{32}\.[a-f0-9]{16}$/))
  const ids = [leader.socketId(), follower.socketId()]
  source.fail()
  await vi.waitFor(() => {
    expect(leader.stats().connected).toBe(false)
    expect(follower.stats().connected).toBe(false)
  })
  expect([leader.socketId(), follower.socketId()]).toEqual(ids)

  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(2))
  const replacement = FakeEventSource.instances[1]!
  expect(new URL(replacement.url).searchParams.get('connection')).toBe(id)
  replacement.dispatchEvent(new Event('open'))
  expect([leader.socketId(), follower.socketId()]).toEqual(ids)
  replacement.emit('murmur.connected', { connection_id: id, protocol: 1 }, '')
  await vi.waitFor(() => expect([leader.socketId(), follower.socketId()]).toEqual([id, id]))
})

it('returns a bare socket ID for a standalone client and clears it on close', async () => {
  const instance = client()
  instance.channel('news')
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const source = FakeEventSource.instances[0]!
  const id = 'a'.repeat(32)
  source.dispatchEvent(new Event('open'))
  source.emit('murmur.connected', { connection_id: id, protocol: 1, capabilities: ['tab-exclusion'] }, '')
  expect(instance.socketId()).toBe(id)
  instance.close()
  expect(instance.socketId()).toBeUndefined()
})

it('closes the old source before opening a replacement after a false-positive steal', async () => {
  const locks = new FakeLocks()
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', { locks })
  const first = client({ shareAcrossTabs: { key: 'steal' }, lifecycle: false })
  const second = client({ shareAcrossTabs: { key: 'steal' }, lifecycle: false })
  const order: string[] = []
  first.channel('news')
  second.channel('news')
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const source = FakeEventSource.instances[0]!
  const close = source.close.bind(source)
  vi.spyOn(source, 'close').mockImplementation(() => { order.push('closed'); close() })
  let grant!: () => void
  let release!: () => void
  const granted = new Promise<void>(resolve => { grant = resolve })
  const released = new Promise<void>(resolve => { release = resolve })
  const hold = locks.request('murmur:v1:steal', { steal: true }, () => {
    grant()
    return released
  })
  await granted
  await vi.waitFor(() => expect(order).toEqual(['closed']))
  expect(first.stats().sharing).toBe('follower')
  release()
  await hold
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(2))
  expect(FakeEventSource.instances.filter(instance => !instance.closed)).toHaveLength(1)
})

it('authorizes for the follower, relays denial and retries on its request', async () => {
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', { locks: new FakeLocks() })
  const auth = vi.fn().mockResolvedValueOnce([]).mockResolvedValue({
    token: 'private-jwt', expires_at: Math.floor(Date.now() / 1000) + 120,
  })
  const followerAuth = vi.fn()
  const first = client({ shareAcrossTabs: true, lifecycle: false, authorizer: auth })
  const second = client({ shareAcrossTabs: true, lifecycle: false, authorizer: followerAuth })
  const denied = vi.fn()
  const attached = vi.fn()
  second.private('orders').error(denied).onAttached(attached)
  await vi.waitFor(() => expect(denied).toHaveBeenCalledExactlyOnceWith(403))
  expect(auth).toHaveBeenCalledTimes(1)
  expect(followerAuth).not.toHaveBeenCalled()
  expect(FakeEventSource.instances).toHaveLength(0)
  expect(first.stats().tabs).toBe(2)
  second.reauthorize('orders')
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const source = FakeEventSource.instances[0]!
  source.dispatchEvent(new Event('open'))
  source.emit('murmur.attached', {}, '')
  await vi.waitFor(() => expect(attached).toHaveBeenCalledOnce())
  second.leave('orders')
  await vi.waitFor(() => expect(source.closed).toBe(true))
})

it('ignores invalid messages and never relays grants or the control credential', async () => {
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', { locks: new FakeLocks() })
  const messages: unknown[] = []
  const Channel = globalThis.BroadcastChannel
  vi.stubGlobal('BroadcastChannel', class extends Channel {
    override postMessage(data: unknown): void {
      messages.push(data)
      super.postMessage(data)
    }
  })
  const options = {
    shareAcrossTabs: { key: 'wire' },
    lifecycle: false as const,
    authorizer: async () => ({ token: 'private-jwt', expires_at: Math.floor(Date.now() / 1000) + 120 }),
  }
  const first = client(options)
  const second = client(options)
  const received = vi.fn()
  first.private('news')
  second.private('news').listen('.update', received)
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const source = FakeEventSource.instances[0]!
  source.dispatchEvent(new Event('open'))
  source.emit('murmur.connected', { connection_id: 'a'.repeat(32), protocol: 1, control: 'server-control' }, '')
  const attacker = new Channel('murmur:v1:wire')
  try {
    const from = 'b'.repeat(16)
    attacker.postMessage({ v: 2, type: 'leader', from })
    attacker.postMessage({ v: 1, type: 'peer', from, value: { topics: [null], hidden: false } })
    attacker.postMessage({ v: 1, type: 'state', from, value: { stats: { connected: true } } })
    attacker.postMessage({ v: 1, type: 'unknown', from })
    source.emit('update', { topic: 'private-news', data: 1 }, '2-0')
    await vi.waitFor(() => expect(received).toHaveBeenCalledExactlyOnceWith(1))
    expect(first.stats().tabs).toBe(2)
    expect(JSON.stringify(messages)).not.toMatch(/private-jwt|server-control/)
  } finally {
    attacker.close()
  }
})

it('coalesces follower whispers independently and only loops successful sends to siblings', async () => {
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', { locks: new FakeLocks() })
  const responses: ((response: Response) => void)[] = []
  const streamFetch = vi.fn<typeof fetch>().mockImplementation(() => new Promise(resolve => responses.push(resolve)))
  const authorizer = async () => ({ token: 'jwt', expires_at: Math.floor(Date.now() / 1000) + 120 })
  const first = client({ shareAcrossTabs: true, lifecycle: false, authorizer, streamFetch })
  const second = client({ shareAcrossTabs: true, lifecycle: false, subscriptionTimeoutMs: 200 })
  const received = vi.fn()
  const self = vi.fn()
  first.private('chat').listenForWhisper('typing', received)
  const sender = second.private('chat').listenForWhisper('typing', self)
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const source = FakeEventSource.instances[0]!
  source.dispatchEvent(new Event('open'))
  source.emit('murmur.connected', { connection_id: 'a'.repeat(32), protocol: 1, capabilities: ['whisper'], control: 'credential' }, '')
  source.emit('murmur.attached', {}, '2-0')
  await vi.waitFor(() => expect(second.socketId()).toBe('a'.repeat(32)))

  const sending = sender.whisper('typing', 1)
  const superseded = sender.whisper('typing', 2)
  const latest = sender.whisper('typing', 3)
  await expect(superseded).resolves.toBe(false)
  await vi.waitFor(() => expect(responses).toHaveLength(1))
  responses[0]!(new Response(null, { status: 202 }))
  await expect(sending).resolves.toBe(true)
  await vi.waitFor(() => expect(responses).toHaveLength(2))
  responses[1]!(new Response(null, { status: 403 }))
  await expect(latest).resolves.toBe(false)
  expect(received).toHaveBeenCalledExactlyOnceWith(1, {})
  expect(self).not.toHaveBeenCalled()

  await expect(sender.whisper('typing', 4)).resolves.toBe(false)
  expect(streamFetch).toHaveBeenCalledTimes(3)
})

it('suspends only while every tab is hidden and resumes when a follower becomes visible', async () => {
  const locks = new FakeLocks()
  class Page extends EventTarget {
    public hidden = false
    public setHidden(hidden: boolean): void {
      this.hidden = hidden
      this.dispatchEvent(new Event('visibilitychange'))
    }
  }
  const firstPage = new Page()
  const secondPage = new Page()
  vi.stubGlobal('navigator', { locks })
  vi.stubGlobal('document', firstPage)
  const first = client({ shareAcrossTabs: true, closeWhenHiddenMs: 25 })
  vi.stubGlobal('document', secondPage)
  const second = client({ shareAcrossTabs: true, closeWhenHiddenMs: 25 })
  first.channel('news')
  second.channel('news')
  await vi.waitFor(() => expect(first.stats().tabs).toBe(2))
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const firstSource = FakeEventSource.instances[0]!
  firstPage.setHidden(true)
  await new Promise(resolve => setTimeout(resolve, 50))
  expect(firstSource.closed).toBe(false)
  secondPage.setHidden(true)
  await vi.waitFor(() => expect(firstSource.closed).toBe(true))
  secondPage.setHidden(false)
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(2))
})

it('steals leadership after silence and closes the revoked source on demotion', async () => {
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', { locks: new FakeLocks() })
  const RealChannel = globalThis.BroadcastChannel
  let firstChannel: BroadcastChannel | undefined
  let frozen = false
  vi.stubGlobal('BroadcastChannel', class extends RealChannel {
    public constructor(name: string) {
      super(name)
      firstChannel ??= this
    }

    public override postMessage(message: unknown): void {
      if (frozen && this === firstChannel) return
      super.postMessage(message)
    }
  })
  const first = client({ shareAcrossTabs: true, lifecycle: false, heartbeatTimeoutMs: 100 })
  const second = client({ shareAcrossTabs: true, lifecycle: false, heartbeatTimeoutMs: 100 })
  first.channel('news')
  second.channel('news')
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  frozen = true
  await vi.waitFor(() => {
    expect(FakeEventSource.instances).toHaveLength(2)
    expect(FakeEventSource.instances[0]!.closed).toBe(true)
    expect(first.stats().sharing).toBe('follower')
    expect(second.stats().sharing).toBe('leader')
  })
})

it('passes sharing through Echo and uses its socket ID for the axios interceptor', async () => {
  const { default: Echo } = await import('laravel-echo')
  const { MurmurConnector } = await import('../src/echo')
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', { locks: new FakeLocks() })
  const use = vi.fn<(intercept: (request: { headers: Record<string, string> }) => unknown) => void>()
  vi.stubGlobal('axios', Object.assign(() => undefined, { interceptors: { request: { use } } }))
  const echo = new Echo<'function'>({
    broadcaster: MurmurConnector, url: 'http://localhost/sse', EventSource: FakeEventSource,
    shareAcrossTabs: true, lifecycle: false,
  })
  try {
    echo.channel('news')
    await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
    const source = FakeEventSource.instances[0]!
    const connectionId = 'a'.repeat(32)
    source.dispatchEvent(new Event('open'))
    source.emit('murmur.connected', { connection_id: connectionId, protocol: 1, capabilities: ['tab-exclusion'] }, '')
    expect(echo.socketId()).toMatch(new RegExp('^' + connectionId + '\\.[a-f0-9]{16}$'))
    const socketId = echo.socketId()
    source.fail()
    expect(echo.socketId()).toBe(socketId)
    const request = { headers: {} }
    use.mock.calls[0]![0](request)
    expect(request.headers).toEqual({ 'X-Socket-Id': echo.socketId() })
  } finally {
    echo.disconnect()
  }
})

it('replays for a lagging tab across a frozen leader takeover and cleans up on thaw', async () => {
  const locks = new FakeLocks()
  let thaw: (() => void) | undefined
  locks.deferRevocation = revoke => { thaw = revoke }
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', { locks })
  const RealChannel = globalThis.BroadcastChannel
  const channels: BroadcastChannel[] = []
  let frozen = false
  vi.stubGlobal('BroadcastChannel', class extends RealChannel {
    public constructor(name: string) {
      super(name)
      channels.push(this)
      this.addEventListener('message', event => {
        if (frozen && this === channels[0]) event.stopImmediatePropagation()
      })
    }

    public override postMessage(message: unknown): void {
      if (frozen && this === channels[0]) return
      super.postMessage(message)
    }
  })
  const first = client({ shareAcrossTabs: true, lifecycle: false, heartbeatTimeoutMs: 100 })
  const second = client({ shareAcrossTabs: true, lifecycle: false, heartbeatTimeoutMs: 100 })
  const one = vi.fn()
  const two = vi.fn()
  first.channel('news').listen('.update', one)
  second.channel('news').listen('.update', two)
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const old = FakeEventSource.instances[0]!
  old.emit('update', { topic: 'news', data: 'before' }, '1-0')
  await vi.waitFor(() => expect(two).toHaveBeenCalledExactlyOnceWith('before'))

  frozen = true
  await vi.waitFor(() => expect(thaw).toBeTypeOf('function'))
  const during = vi.fn()
  second.channel('other').listen('.update', during)
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(2))
  expect(old.closed).toBe(false)
  const replacement = FakeEventSource.instances[1]!
  const url = new URL(replacement.url)
  expect(url.searchParams.get('lastEventId')).toBe('1-0')
  expect(url.searchParams.get('topics')?.split(',').sort()).toEqual(['news', 'other'])

  replacement.emit('update', { topic: 'news', data: 'before' }, '1-0')
  replacement.emit('update', { topic: 'other', data: 'joined during takeover' }, '2-0')
  replacement.emit('update', { topic: 'news', data: 'after' }, '3-0')
  await vi.waitFor(() => expect(two.mock.calls).toEqual([['before'], ['after']]))
  expect(one.mock.calls).toEqual([['before']])

  const recovered = vi.fn()
  channels[0]!.addEventListener('message', ({ data }) => {
    if (data.type === 'recovered') recovered()
  })
  frozen = false
  thaw!()
  await vi.waitFor(() => expect(old.closed).toBe(true))
  old.emit('update', { topic: 'news', data: 'stale' }, '4-0')
  await vi.waitFor(() => {
    expect(recovered).toHaveBeenCalledOnce()
  })
  expect(FakeEventSource.instances).toHaveLength(2)
  await vi.waitFor(() => expect(one.mock.calls).toEqual([['before'], ['after']]))
  expect(two.mock.calls).toEqual([['before'], ['after']])
  expect(during).toHaveBeenCalledExactlyOnceWith('joined during takeover')
  first.close()
  second.close()
  await vi.waitFor(() => expect(locks.busy).toBe(false))
  for (const bus of channels) expect(() => bus.postMessage({})).toThrow()
})

it('transfers an existing presence roster and relays subsequent failures and transitions', async () => {
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', { locks: new FakeLocks() })
  const options = {
    shareAcrossTabs: true,
    lifecycle: false as const,
    authorizer: async () => ({ token: 'jwt', expires_at: Math.floor(Date.now() / 1000) + 120 }),
  }
  const leader = client(options)
  const initial = vi.fn()
  leader.presence('room').here(initial)
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const source = FakeEventSource.instances[0]!
  source.dispatchEvent(new Event('open'))
  source.emit('murmur.connected', { connection_id: 'a'.repeat(32), protocol: 1, capabilities: ['presence'] }, '')
  source.emit('murmur.attached', {}, '1-0')
  source.emit('murmur.presence.members', { topic: 'presence-room', part: 0, position: null, members: [{ id: 'alice' }] }, '')
  await vi.waitFor(() => expect(initial).toHaveBeenCalledExactlyOnceWith([{ id: 'alice' }]))
  const follower = client(options)
  const here = vi.fn()
  const joining = vi.fn()
  const leaving = vi.fn()
  const failure = vi.fn()
  const roster = follower.presence('room').here(here).joining(joining).leaving(leaving).presenceError(failure)
  await vi.waitFor(() => expect(here).toHaveBeenCalledExactlyOnceWith([{ id: 'alice' }]))
  source.emit('murmur.presence.joined', { topic: 'presence-room', data: { id: 'bob' } }, '2-0')
  source.emit('murmur.presence.left', { topic: 'presence-room', data: { id: 'alice' } }, '3-0')
  source.emit('murmur.presence.failed', { topic: 'presence-room', reason: 'unavailable' }, '')
  await vi.waitFor(() => expect(failure).toHaveBeenCalledExactlyOnceWith({ reason: 'unavailable' }))
  expect(joining).toHaveBeenCalledExactlyOnceWith({ id: 'bob' })
  expect(leaving).toHaveBeenCalledExactlyOnceWith({ id: 'alice' })
  expect(roster.members()).toEqual([{ id: 'bob' }])
})

it('releases the lock on a cached page and rejoins on restore', async () => {
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', { locks: new FakeLocks() })
  const listeners: EventListener[] = []
  vi.stubGlobal('addEventListener', (name: string, listener: EventListener) => {
    if (name === 'pagehide' || name === 'pageshow') listeners.push(listener)
  })
  vi.stubGlobal('removeEventListener', () => {})
  const first = client({ shareAcrossTabs: true })
  const second = client({ shareAcrossTabs: true })
  const received = vi.fn()
  first.channel('news').listen('.update', received)
  second.channel('news').listen('.update', vi.fn())
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const old = FakeEventSource.instances[0]!
  listeners[0]!(Object.assign(new Event('pagehide'), { persisted: true }))
  expect(old.closed).toBe(true)
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(2))
  expect(second.stats().sharing).toBe('leader')
  listeners[1]!(Object.assign(new Event('pageshow'), { persisted: true }))
  await vi.waitFor(() => expect(second.stats().tabs).toBe(2))
  FakeEventSource.instances[1]!.emit('update', { topic: 'news', data: 'restored' }, '4-0')
  await vi.waitFor(() => expect(received).toHaveBeenCalledExactlyOnceWith('restored'))
})

it('holds the lock and honors Retry-After when a takeover request receives 503', async () => {
  const locks = new FakeLocks()
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', { locks })
  const first = client({ shareAcrossTabs: true, lifecycle: false })
  const dates: number[] = []
  let body: ReadableStreamDefaultController<Uint8Array> | undefined
  const streamFetch = vi.fn<typeof fetch>().mockImplementation(async () => {
    dates.push(Date.now())
    if (dates.length === 1) return new Response(null, { status: 503, headers: { 'Retry-After': '1' } })
    return new Response(new ReadableStream({ start(controller) { body = controller } }), {
      headers: { 'Content-Type': 'text/event-stream' },
    })
  })
  const next = client({ shareAcrossTabs: true, lifecycle: false, transport: 'fetch', streamFetch, retryMs: 20, maxRetryMs: 1500, retryJitter: 0 })
  const waiting = client({ shareAcrossTabs: true, lifecycle: false })
  first.channel('news')
  const received = vi.fn()
  next.channel('news').listen('.update', received)
  waiting.channel('news')
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  FakeEventSource.instances[0]!.emit('murmur.attached', {}, '8-0')
  await vi.waitFor(() => expect(next.stats().lastEventId).toBe('8-0'))
  first.close()
  await vi.waitFor(() => {
    expect(next.stats()).toMatchObject({ sharing: 'leader', connected: false, disconnections: 1 })
    expect(waiting.stats()).toMatchObject({ sharing: 'follower', connected: false, disconnections: 1 })
  })
  await vi.waitFor(() => expect(dates).toHaveLength(2), { timeout: 1800 })
  expect(dates[1]! - dates[0]!).toBeGreaterThanOrEqual(950)
  const headers = new Headers(streamFetch.mock.calls[1]![1]?.headers)
  expect(headers.get('Last-Event-ID')).toBe('8-0')
  body!.enqueue(new TextEncoder().encode('id: 9-0\nevent: update\ndata: {"topic":"news","data":1}\n\n'))
  await vi.waitFor(() => expect(received).toHaveBeenCalledExactlyOnceWith(1))
})

it('gives a late follower a replay baseline before it receives its first live event', async () => {
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', { locks: new FakeLocks() })
  const first = client({ shareAcrossTabs: true, lifecycle: false })
  first.channel('news').listen('.update', vi.fn())
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const source = FakeEventSource.instances[0]!
  source.dispatchEvent(new Event('open'))
  source.emit('murmur.connected', { connection_id: 'a'.repeat(32), protocol: 1 }, '')
  source.emit('murmur.attached', {}, '9-0')
  const second = client({ shareAcrossTabs: true, lifecycle: false })
  const attached = vi.fn()
  second.channel('news').listen('.update', vi.fn()).onAttached(attached)
  await vi.waitFor(() => expect(attached).toHaveBeenCalledOnce())
  expect(second.stats().lastEventId).toBe('9-0')
  first.close()
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(2))
  expect(new URL(FakeEventSource.instances[1]!.url).searchParams.get('lastEventId')).toBe('9-0')
})

it('suffixes a tab that joins while the leader reconnects', async () => {
  vi.stubGlobal('document', new EventTarget())
  vi.stubGlobal('navigator', { locks: new FakeLocks() })
  const options = { shareAcrossTabs: true, lifecycle: false as const, retryMs: 5000, retryJitter: 0 }
  const leader = client(options)
  leader.channel('news')
  await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
  const source = FakeEventSource.instances[0]!
  const id = 'a'.repeat(32)
  source.dispatchEvent(new Event('open'))
  source.emit('murmur.connected', { connection_id: id, capabilities: ['tab-exclusion'], protocol: 1 }, '')
  expect(leader.socketId()).toMatch(/\./)
  source.fail()
  await vi.waitFor(() => expect(leader.stats().connected).toBe(false))
  const late = client(options)
  late.channel('news')
  await vi.waitFor(() => expect(late.stats().connectionId).toBe(id))
  expect(late.socketId()).toMatch(new RegExp('^' + id + '\\.[a-f0-9]{16}$'))
})
