import Echo, { type EchoOptions } from 'laravel-echo'
import { afterEach, assert, beforeEach, expect, it, vi } from 'vitest'
import { MurmurConnector, type MurmurConnectorOptions } from '../src/echo'
import { Murmur } from '../src/index'
import { FakeEventSource } from './fake-event-source'
import { authFetch, flush, nowSeconds, reset, topicsOf, wait } from './helpers'

/** The Echo instances to disconnect after the current test. */
const instances: Echo<'function'>[] = []

/** Creates a real Echo instance, passing through auth providers supported at runtime. */
function echo(options: Partial<MurmurConnectorOptions> = {}): Echo<'function'> {
  const { auth, ...overrides } = options
  const instance = new Echo<'function'>({
    broadcaster: MurmurConnector,
    url: 'https://app.test/sse',
    EventSource: FakeEventSource,
    fetch: authFetch({ token: 'jwt-echo', expires_at: nowSeconds() + 900 }),
    retryMs: 10,
    ...overrides,
    auth: auth as EchoOptions<'function'>['auth'],
  })
  instances.push(instance)
  return instance
}

/** Narrows the connector that Echo's declarations omit for custom drivers. */
function connectorOf(instance: Echo<'function'>): MurmurConnector {
  const connector: unknown = instance.connector
  assert.instanceOf(connector, MurmurConnector)
  return connector
}

/** Gets a specific connection after pending subscription work has run. */
async function connection(index = 0): Promise<FakeEventSource> {
  await flush()
  const source = FakeEventSource.instances[index]
  assert.isDefined(source)
  return source
}

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['Date', 'setTimeout', 'clearTimeout'] })
})

afterEach(() => {
  for (const instance of instances.splice(0)) {
    instance.disconnect()
  }
  vi.unstubAllGlobals()
  reset()
  vi.useRealTimers()
})

it('delivers public and authorized private events through Echo', async () => {
  const instance = echo()
  const publicly = vi.fn()
  const privately = vi.fn()
  instance.listen('orders', 'Shipped', publicly)
  instance.private('orders').listen('Shipped', privately)
  const source = await connection()

  source.emit('App\\Events\\Shipped', { topic: 'orders', data: 1 }, '1-0')
  source.emit('App\\Events\\Shipped', { topic: 'private-orders', data: 2 }, '2-0')

  expect(topicsOf(source)).toEqual(['orders', 'private-orders'])
  expect(new URL(source.url).searchParams.get('token')).toBe('jwt-echo')
  expect(authFetch.calls).toEqual([{ body: { channel_name: 'private-orders' } }])
  expect(publicly).toHaveBeenCalledExactlyOnceWith(1)
  expect(privately).toHaveBeenCalledExactlyOnceWith(2)
})

it.each([
  { event: 'Sub.Shipped', wire: 'Shop\\Events\\Sub\\Shipped' },
  { event: 'Sub\\Shipped', wire: 'Shop\\Events\\Sub\\Shipped' },
  { event: '.order.shipped', wire: 'order.shipped' },
  { event: '\\Other\\Events\\Shipped', wire: 'Other\\Events\\Shipped' },
  { event: '..order.shipped', wire: '.order.shipped' },
])('formats $event as $wire with the configured namespace', async ({ event, wire }) => {
  const callback = vi.fn()
  echo({ namespace: 'Shop.Events' }).channel('orders').listen(event, callback)
  const source = await connection()

  source.emit(wire, { topic: 'orders', data: 1 }, '1-0')

  expect(callback).toHaveBeenCalledExactlyOnceWith(1)
})

it('converts dots to backslashes even when the namespace is disabled', async () => {
  const callback = vi.fn()
  echo({ namespace: false }).channel('orders').listen('Sub.Shipped', callback)
  const source = await connection()

  source.emit('Sub\\Shipped', { topic: 'orders', data: 1 }, '1-0')

  expect(callback).toHaveBeenCalledExactlyOnceWith(1)
})

it.each(['public', 'private'] as const)('removes one or all callbacks on a %s channel', async kind => {
  const instance = echo()
  const name = 'orders'
  const topic = kind === 'private' ? 'private-orders' : name
  const channel = kind === 'private' ? instance.private(name) : instance.channel(name)
  const first = vi.fn()
  const second = vi.fn()
  channel.listen('Sub.Shipped', first).listen('Sub.Shipped', second)
  const source = await connection()

  channel.stopListening('Sub\\Shipped', first)
  source.emit('App\\Events\\Sub\\Shipped', { topic, data: 1 }, '1-0')
  channel.stopListening('Sub.Shipped')
  source.emit('App\\Events\\Sub\\Shipped', { topic, data: 2 }, '2-0')

  expect(first).not.toHaveBeenCalled()
  expect(second).toHaveBeenCalledExactlyOnceWith(1)
})

it('delivers notifications and removes only the requested notification callback', async () => {
  const first = vi.fn()
  const second = vi.fn()
  const channel = echo().private('users.1').notification(first).notification(second)
  const source = await connection()
  const event = 'Illuminate\\Notifications\\Events\\BroadcastNotificationCreated'

  source.emit(event, { topic: 'private-users.1', data: { id: 'first' } }, '1-0')
  channel.stopListeningForNotification(first)
  source.emit(event, { topic: 'private-users.1', data: { id: 'second' } }, '2-0')

  expect(first).toHaveBeenCalledExactlyOnceWith({ id: 'first' })
  expect(second.mock.calls).toEqual([[{ id: 'first' }], [{ id: 'second' }]])
})

it('leaves the exact wire channel and leaves both variants by their base name', async () => {
  const instance = echo()
  const publicly = vi.fn()
  const privately = vi.fn()
  const publicChannel = instance.channel('orders').listen('.shipped', publicly)
  const privateChannel = instance.private('orders').listen('.shipped', privately)
  const first = await connection()

  instance.leaveChannel('private-orders')
  first.emit('shipped', { topic: 'private-orders', data: 1 }, '1-0')
  first.emit('shipped', { topic: 'orders', data: 2 }, '2-0')
  const second = await connection(1)
  expect(topicsOf(second)).toEqual(['orders'])
  expect(instance.channel('orders')).toBe(publicChannel)
  expect(instance.private('orders')).not.toBe(privateChannel)
  const third = await connection(2)

  instance.leave('orders')
  third.emit('shipped', { topic: 'orders', data: 3 }, '3-0')
  third.emit('shipped', { topic: 'private-orders', data: 4 }, '4-0')
  await flush()

  expect(privately).not.toHaveBeenCalled()
  expect(publicly).toHaveBeenCalledExactlyOnceWith(2)
  expect(third.closed).toBe(true)
  expect(connectorOf(instance).murmur.stats().channels).toBe(0)
})

it('leaves all channels through the registry Echo iterates', async () => {
  const instance = echo()
  instance.channel('__proto__')
  instance.private('orders')
  const source = await connection()

  instance.leaveAllChannels()

  expect(source.closed).toBe(true)
  expect(connectorOf(instance).murmur.stats().channels).toBe(0)
})

it('keeps one authorized subscription for a private wire name', async () => {
  const instance = echo()
  const channel = instance.channel('private-orders')
  expect(instance.private('orders')).toBe(channel)
  const source = await connection()
  expect(topicsOf(source)).toEqual(['private-orders'])

  instance.leaveChannel('private-orders')

  expect(source.closed).toBe(true)
  expect(connectorOf(instance).murmur.stats().channels).toBe(0)
})

it('throws an unsupported-channel error for encrypted channels', () => {
  const instance = echo()

  expect(() => instance.encryptedPrivate('orders')).toThrow(/does not support encrypted private channels\.$/)
  expect(() => connectorOf(instance).encryptedPrivateChannel('orders')).toThrow(/Murmur does not support encrypted private channels/)
})

it.each(['private', 'presence'] as const)('routes marked client events separately on %s channels', async kind => {
  const send = vi.fn<typeof fetch>(async () => new Response(null, { status: 202 }))
  const instance = echo({ streamFetch: send })
  const channel = kind === 'private' ? instance.private('orders') : instance.join('orders')
  const whisper = vi.fn()
  const broadcast = vi.fn()
  expect(channel.listenForWhisper('typing', whisper).whisper('typing', { id: 1 })).toBe(channel)
  channel.listen('.client-typing', broadcast)
  const source = await connection()

  source.emit('murmur.connected', {
    connection_id: 'a'.repeat(32), protocol: 1, control: 'control-echo', capabilities: ['presence', 'whisper'],
  }, '')
  source.emit('murmur.attached', {}, '1-0')
  expect(channel.whisper('typing', { id: 1 })).toBe(channel)
  expect(send).toHaveBeenCalledExactlyOnceWith('https://app.test/sse/whisper', expect.objectContaining({
    method: 'POST',
    headers: { Authorization: 'Bearer control-echo', 'Content-Type': 'application/json' },
    body: JSON.stringify({ topic: kind + '-orders', event: 'client-typing', data: { id: 1 } }),
  }))

  source.emit('client-typing', { topic: kind + '-orders', data: { id: 2 } }, '1-0')
  source.emit('client-typing', { topic: kind + '-orders', data: { id: 3 }, whisper: true }, '')
  channel.stopListeningForWhisper('typing', whisper)
  source.emit('client-typing', { topic: kind + '-orders', data: { id: 4 }, whisper: true }, '')

  expect(whisper).toHaveBeenCalledExactlyOnceWith({ id: 3 })
  expect(broadcast).toHaveBeenCalledExactlyOnceWith({ id: 2 })
})

it('warns once about whispers on public channels', () => {
  const channel = echo().channel('orders')
  const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
  const callback = vi.fn()
  expect(channel.listenForWhisper('typing', callback).listenForWhisper('typing', callback)).toBe(channel)
  expect(warn).toHaveBeenCalledTimes(1)
})

it('reports attachment once per channel and again after a transport failure', async () => {
  const instance = echo({ retryJitter: 0 })
  const firstSubscribed = vi.fn()
  const secondSubscribed = vi.fn()
  instance.channel('orders').subscribed(firstSubscribed)
  const first = await connection()
  first.dispatchEvent(new Event('open'))
  expect(firstSubscribed).not.toHaveBeenCalled()
  first.emit('murmur.attached', {}, '')

  instance.channel('news').subscribed(secondSubscribed)
  const second = await connection(1)
  second.dispatchEvent(new Event('open'))
  expect(firstSubscribed).toHaveBeenCalledExactlyOnceWith()
  expect(secondSubscribed).not.toHaveBeenCalled()
  second.emit('murmur.attached', {}, '')
  expect(firstSubscribed).toHaveBeenCalledExactlyOnceWith()
  expect(secondSubscribed).toHaveBeenCalledExactlyOnceWith()

  second.fail()
  await wait(10)
  const incomplete = await connection(2)
  incomplete.dispatchEvent(new Event('open'))
  expect(instance.connectionStatus()).toBe('connected')
  incomplete.fail()
  expect(instance.connectionStatus()).toBe('reconnecting')
  await wait(20)
  const retry = await connection(3)
  retry.dispatchEvent(new Event('open'))
  expect(firstSubscribed).toHaveBeenCalledTimes(1)
  expect(secondSubscribed).toHaveBeenCalledTimes(1)
  retry.emit('murmur.attached', {}, '')
  instance.leaveChannel('orders')
  const remaining = await connection(4)
  remaining.dispatchEvent(new Event('open'))
  remaining.emit('murmur.attached', {}, '')

  expect(firstSubscribed).toHaveBeenCalledTimes(2)
  expect(secondSubscribed).toHaveBeenCalledTimes(2)
})

it('waits for the next attach marker when a subscription callback joins a channel', async () => {
  const instance = echo()
  const subscribed = vi.fn()
  instance.channel('orders').subscribed(() => instance.channel('news').subscribed(subscribed))
  const first = await connection()
  first.dispatchEvent(new Event('open'))
  first.emit('murmur.attached', {}, '')

  expect(subscribed).not.toHaveBeenCalled()
  const next = await connection(1)
  next.dispatchEvent(new Event('open'))
  expect(subscribed).not.toHaveBeenCalled()
  next.emit('murmur.attached', {}, '')
  expect(subscribed).toHaveBeenCalledExactlyOnceWith()
})

it('reports a denial only to the private channel that was refused', async () => {
  const fetch = vi.fn(authFetch({ token: 'allowed', expires_at: nowSeconds() + 900 }))
    .mockResolvedValueOnce(new Response(null, { status: 403 }))
  const instance = echo({ fetch })
  const deniedError = vi.fn()
  const deniedSubscribed = vi.fn()
  const allowedError = vi.fn()
  const allowedSubscribed = vi.fn()
  const publicError = vi.fn()
  instance.private('orders').error(deniedError).subscribed(deniedSubscribed)
  instance.private('alerts').error(allowedError).subscribed(allowedSubscribed)
  instance.channel('news').error(publicError)

  const source = await connection()
  source.dispatchEvent(new Event('open'))
  source.emit('murmur.attached', {}, '')
  await wait(10)

  expect(deniedError).toHaveBeenCalledExactlyOnceWith(403)
  expect(deniedSubscribed).not.toHaveBeenCalled()
  expect(allowedError).not.toHaveBeenCalled()
  expect(allowedSubscribed).toHaveBeenCalledExactlyOnceWith()
  expect(publicError).not.toHaveBeenCalled()
  expect(topicsOf(source)).toEqual(['private-alerts', 'news'])
  expect(FakeEventSource.instances).toHaveLength(1)
})

it('uses the announced socket ID and closes the client and pending retries on disconnect', async () => {
  const instance = echo()
  expect(instance.socketId()).toBe('')
  const { murmur } = connectorOf(instance)
  expect(murmur).toBeInstanceOf(Murmur)
  instance.channel('news')
  const source = await connection()
  source.dispatchEvent(new Event('open'))
  expect(instance.socketId()).toBe('')
  const id = '0123456789abcdef0123456789abcdef'
  source.emit('murmur.connected', { connection_id: id, protocol: 1 }, '')
  expect(instance.socketId()).toBe(id)
  const stream = murmur.stream('https://app.test/sse?topics=stream')
  const streamSource = await connection(1)
  source.fail()
  expect(instance.socketId()).toBe(id)

  instance.disconnect()
  await wait(50)

  expect(instance.socketId()).toBe('')
  expect(source.closed).toBe(true)
  expect(streamSource.closed).toBe(true)
  expect(FakeEventSource.instances).toHaveLength(2)
  expect(murmur.stats().channels).toBe(0)
  stream.close()
})

it('works with the installed Vue, axios, jQuery and Turbo Echo interceptors before and after announcement', async () => {
  const vueClients: ((request: { headers: Headers }, next: () => void) => void)[] = []
  const axiosUse = vi.fn<(interceptor: (request: { headers: Record<string, string> }) => void) => void>()
  const jqueryPrefilter = vi.fn<(interceptor: (options: object, original: object, request: {
    setRequestHeader: (name: string, value: string) => void
  }) => void) => void>()
  const documentEvents = new EventTarget()
  vi.stubGlobal('Vue', { http: { interceptors: vueClients } })
  vi.stubGlobal('axios', Object.assign(() => {}, { interceptors: { request: { use: axiosUse } } }))
  vi.stubGlobal('jQuery', Object.assign(() => {}, { ajax: () => {}, ajaxPrefilter: jqueryPrefilter }))
  vi.stubGlobal('Turbo', {})
  vi.stubGlobal('document', documentEvents)

  const instance = echo()
  instance.channel('news')
  const source = await connection()
  const vue = vueClients[0]
  const axios = axiosUse.mock.calls[0]?.[0]
  const jquery = jqueryPrefilter.mock.calls[0]?.[0]
  assert.isDefined(vue)
  assert.isDefined(axios)
  assert.isDefined(jquery)
  const id = '0123456789abcdef0123456789abcdef'

  for (const announced of [false, true]) {
    if (announced) {
      source.dispatchEvent(new Event('open'))
      source.emit('murmur.connected', { connection_id: id, protocol: 1 }, '')
    }
    const vueHeaders = new Headers()
    const axiosHeaders: Record<string, string> = {}
    const setRequestHeader = vi.fn()
    const turboHeaders: Record<string, string> = {}
    const turboEvent = Object.assign(new Event('turbo:before-fetch-request'), {
      detail: { fetchOptions: { headers: turboHeaders } },
    })
    vue({ headers: vueHeaders }, () => {})
    axios({ headers: axiosHeaders })
    jquery({}, {}, { setRequestHeader })
    documentEvents.dispatchEvent(turboEvent)

    expect(vueHeaders.get('X-Socket-ID')).toBe(announced ? id : null)
    expect(axiosHeaders).toEqual(announced ? { 'X-Socket-Id': id } : {})
    expect(setRequestHeader.mock.calls).toEqual(announced ? [['X-Socket-Id', id]] : [])
    expect(turboHeaders).toEqual({ 'X-Socket-Id': announced ? id : '' })
  }
})

it('can connect again after disconnecting', async () => {
  const instance = echo()
  instance.channel('news')
  const first = await connection()

  instance.disconnect()
  connectorOf(instance).connect()
  instance.private('orders')
  const second = await connection(1)
  expect(first.closed).toBe(true)
  expect(topicsOf(second)).toEqual(['private-orders'])
})

it('reports connection transitions using Echo status names and unsubscribes', async () => {
  const instance = echo({ retryJitter: 0 })
  const status = vi.fn()
  const unsubscribe = connectorOf(instance).onConnectionChange(status)
  expect(instance.connectionStatus()).toBe('disconnected')
  expect(status).not.toHaveBeenCalled()
  expect(FakeEventSource.instances).toHaveLength(0)

  instance.channel('news')
  expect(instance.connectionStatus()).toBe('connecting')
  const first = await connection()
  first.dispatchEvent(new Event('open'))
  expect(instance.connectionStatus()).toBe('connected')
  first.fail()
  expect(instance.connectionStatus()).toBe('reconnecting')
  await wait(10)
  const second = await connection(1)
  second.dispatchEvent(new Event('open'))
  instance.leaveChannel('news')
  expect(instance.connectionStatus()).toBe('disconnected')
  expect(status.mock.calls).toEqual([
    ['connecting'], ['connected'], ['reconnecting'], ['connected'], ['disconnected'],
  ])

  unsubscribe()
  instance.channel('news')
  const third = await connection(2)
  third.dispatchEvent(new Event('open'))
  instance.disconnect()
  expect(instance.connectionStatus()).toBe('disconnected')
  expect(status).toHaveBeenCalledTimes(5)
})

it('reports disconnected when every private channel is denied and connects on reauthorization', async () => {
  const fetch = vi.fn(authFetch({ token: 'allowed', expires_at: nowSeconds() + 900 }))
    .mockResolvedValueOnce(new Response(null, { status: 403 }))
    .mockResolvedValueOnce(new Response(null, { status: 419 }))
  const instance = echo({ fetch })
  const m = connectorOf(instance).murmur
  const connected = vi.fn()
  const disconnected = vi.fn()
  const onStatus = vi.fn()
  m.on('connected', connected)
  m.on('disconnected', disconnected)
  connectorOf(instance).onConnectionChange(onStatus)
  instance.private('orders')
  instance.private('alerts')
  await wait(100)

  expect(instance.connectionStatus()).toBe('disconnected')
  expect(m.stats()).toMatchObject({ connected: false, channels: 2, connections: 0, disconnections: 0 })
  expect(connected).not.toHaveBeenCalled()
  expect(disconnected).not.toHaveBeenCalled()
  expect(FakeEventSource.instances).toHaveLength(0)
  expect(vi.getTimerCount()).toBe(0)

  m.reauthorize('orders')
  const source = await connection()
  expect(instance.connectionStatus()).toBe('connecting')
  source.dispatchEvent(new Event('open'))
  expect(instance.connectionStatus()).toBe('connected')
  expect(connected).toHaveBeenCalledExactlyOnceWith()

  m.leave('orders')
  await flush()
  expect(instance.connectionStatus()).toBe('disconnected')
  expect(m.stats().connected).toBe(false)
  expect(disconnected).not.toHaveBeenCalled()
  expect(onStatus.mock.calls).toEqual([
    ['connecting'], ['disconnected'], ['connecting'], ['connected'], ['connecting'], ['disconnected'],
  ])
})

it('reports failed when the subscription exceeds the URL budget and recovers when it fits', async () => {
  const fetch = authFetch({ token: 'x'.repeat(7000), expires_at: nowSeconds() + 900 })
  const instance = echo({ fetch })
  const m = connectorOf(instance).murmur
  const error = vi.fn()
  const disconnected = vi.fn()
  m.on('error', error)
  m.on('disconnected', disconnected)
  instance.channel('news')
  instance.private('orders')
  await wait(100)

  expect(instance.connectionStatus()).toBe('failed')
  expect(m.stats()).toMatchObject({ connected: false, connections: 0, disconnections: 0 })
  expect(error).toHaveBeenCalledExactlyOnceWith(expect.any(Error))
  expect(disconnected).not.toHaveBeenCalled()
  expect(FakeEventSource.instances).toHaveLength(0)
  expect(vi.getTimerCount()).toBe(0)

  instance.leaveChannel('private-orders')
  const source = await connection()
  expect(instance.connectionStatus()).toBe('connecting')
  source.dispatchEvent(new Event('open'))
  expect(instance.connectionStatus()).toBe('connected')
  instance.leaveChannel('news')
  expect(instance.connectionStatus()).toBe('disconnected')
  expect(m.stats().connected).toBe(false)
  expect(disconnected).not.toHaveBeenCalled()
})

it('requires a non-empty SSE URL', () => {
  expect(() => new Echo({ broadcaster: MurmurConnector })).toThrow(/Murmur.*url/)
  expect(() => echo({ url: '' })).toThrow(/Murmur.*url/)
})

it('passes the auth request options and sends the bearer token without mutating headers', async () => {
  const headers = { authorization: 'old', 'X-Test': 'kept' }
  const fetch = vi.fn(authFetch({ token: 'credentials', expires_at: nowSeconds() + 900 }))
  const instance = echo({
    url: 'https://sse.test/events',
    authEndpoint: 'https://api.test/tokens',
    auth: { headers, credentials: 'omit' },
    bearerToken: 'secret',
    withCredentials: true,
    fetch,
  })
  instance.private('orders')
  const source = await connection()
  const [url, init] = fetch.mock.calls[0] ?? []

  expect(url).toBe('https://api.test/tokens')
  expect(init?.credentials).toBe('omit')
  expect(new Headers(init?.headers).get('Authorization')).toBe('Bearer secret')
  expect(new Headers(init?.headers).get('X-Test')).toBe('kept')
  expect(headers.authorization).toBe('old')
  expect(new URL(source.url).origin + new URL(source.url).pathname).toBe('https://sse.test/events')
  expect(source.withCredentials).toBe(true)
})

it.each([
  { global: 'laravel', option: 'option', meta: 'meta', expected: 'laravel' },
  { global: '', option: 'option', meta: 'meta', expected: 'option' },
  { global: undefined, option: null, meta: 'meta', expected: 'meta' },
  { global: undefined, option: '', meta: '', expected: 'supplied' },
])('resolves CSRF to $expected with Echo precedence and preserves the supplied headers', async ({
  global, option, meta, expected,
}) => {
  const querySelector = vi.fn(() => ({ getAttribute: (name: string) => name === 'content' ? meta : null }))
  vi.stubGlobal('window', { Laravel: { csrfToken: global } })
  vi.stubGlobal('document', { querySelector, cookie: '' })
  const headers = { 'x-csrf-token': 'supplied' }
  const fetch = vi.fn(authFetch({ token: 'authorized', expires_at: nowSeconds() + 900 }))
  echo({ csrfToken: option, auth: { headers }, fetch }).private('orders')
  await connection()

  const [endpoint, init] = fetch.mock.calls[0] ?? []
  expect(endpoint).toBe('/broadcasting/auth')
  expect(new Headers(init?.headers).get('X-CSRF-TOKEN')).toBe(expected)
  expect(headers).toEqual({ 'x-csrf-token': 'supplied' })
  expect(querySelector.mock.calls).toEqual(global || option ? [] : [['meta[name="csrf-token"]']])
})

it.each(['stale', undefined])('reads the refreshed Laravel CSRF token after a 419 with initial token %s', async initial => {
  const Laravel = { csrfToken: initial }
  vi.stubGlobal('window', { Laravel })
  const fetch = vi.fn(authFetch({ token: 'authorized', expires_at: nowSeconds() + 900 }))
    .mockResolvedValueOnce(new Response(null, { status: 419 }))
  const instance = echo({ fetch })
  const denied = vi.fn()
  instance.private('orders').error(denied)
  await flush()
  expect(denied).toHaveBeenCalledExactlyOnceWith(419)

  Laravel.csrfToken = 'refreshed'
  connectorOf(instance).murmur.reauthorize('orders')
  await connection()
  expect(fetch.mock.calls.map(([, init]) => new Headers(init?.headers).get('X-CSRF-TOKEN')))
    .toEqual([initial ?? null, 'refreshed'])
})

it('evaluates asynchronous headers at each token request when a bearer token is supplied', async () => {
  const fetch = vi.fn(authFetch({ token: 'dynamic', expires_at: nowSeconds() + 900 }))
  const headers = vi.fn()
    .mockResolvedValueOnce({ 'X-Rotating': 'first' })
    .mockResolvedValueOnce({ 'X-Rotating': 'second' })
  const instance = echo({ auth: { headers }, bearerToken: 'secret', fetch })
  instance.private('orders')
  await connection()
  instance.private('news')
  await connection(1)

  expect(fetch.mock.calls.map(([, init]) => {
    const requestHeaders = new Headers(init?.headers)
    return [requestHeaders.get('Authorization'), requestHeaders.get('X-Rotating')]
  })).toEqual([['Bearer secret', 'first'], ['Bearer secret', 'second']])
})

it('uses a custom authorizer and forwards the retry and token refresh settings', async () => {
  const fetch = vi.fn<typeof globalThis.fetch>()
  const authorizer = vi.fn<NonNullable<MurmurConnectorOptions['authorizer']>>()
    .mockResolvedValue({ token: 'custom', expires_at: nowSeconds() + 20 })
  const instance = echo({ fetch, authorizer, retryMs: 12, maxRetryMs: 12, retryJitter: 0, tokenRefreshMarginSeconds: 25 })
  instance.private('orders')
  const first = await connection()
  first.dispatchEvent(new Event('open'))
  first.fail()
  await wait(11)
  expect(FakeEventSource.instances).toHaveLength(1)
  await wait(1)
  const second = await connection(1)
  second.fail()
  await wait(12)

  expect(FakeEventSource.instances).toHaveLength(3)
  expect(authorizer).toHaveBeenCalledTimes(3)
  expect(authorizer).toHaveBeenLastCalledWith(['private-orders'], expect.any(AbortSignal))
  expect(fetch).not.toHaveBeenCalled()
  expect(new URL(second.url).searchParams.get('token')).toBe('custom')
})

it('uses stream options on the exposed Murmur client', async () => {
  const connector = connectorOf(echo({ streamMaxFailures: 1 }))
  const expired = vi.fn()
  connector.murmur.stream('https://app.test/sse?topics=stream').on('expired', expired)
  const source = await connection()

  source.fail()

  expect(expired).toHaveBeenCalledExactlyOnceWith()
})

it('isolates channels, listeners, connections, and bearer headers across Echo instances', async () => {
  const fetch = vi.fn(authFetch({ token: 'jwt-echo', expires_at: nowSeconds() + 900 }))
  const first = echo({ bearerToken: 'first', url: 'https://first.test/sse', fetch })
  const second = echo({ url: 'https://second.test/sse', fetch })
  const onlyFirst = vi.fn()
  const onlySecond = vi.fn()
  first.private('orders').listen('.shipped', onlyFirst)
  second.private('orders').listen('.shipped', onlySecond)
  await flush()
  const firstSource = FakeEventSource.instances.find(source => source.url.startsWith('https://first.test/'))
  const secondSource = FakeEventSource.instances.find(source => source.url.startsWith('https://second.test/'))
  assert.isDefined(firstSource)
  assert.isDefined(secondSource)

  firstSource.emit('shipped', { topic: 'private-orders', data: 1 }, '1-0')
  first.disconnect()
  secondSource.emit('shipped', { topic: 'private-orders', data: 2 }, '1-0')

  expect(onlyFirst).toHaveBeenCalledExactlyOnceWith(1)
  expect(onlySecond).toHaveBeenCalledExactlyOnceWith(2)
  expect(firstSource.closed).toBe(true)
  expect(secondSource.closed).toBe(false)
  expect(fetch.mock.calls.map(([, init]) => new Headers(init?.headers).get('Authorization')))
    .toEqual(expect.arrayContaining(['Bearer first', null]))
})

it('keeps Echo connected while a live join is confirmed', async () => {
  const change = vi.fn(async () => Response.json({
    topics: ['news', 'other'], denied: [], expires_at: null, position: null,
  }))
  const instance = echo({ streamFetch: change })
  const status = vi.fn()
  connectorOf(instance).onConnectionChange(status)
  instance.channel('news')
  const source = await connection()
  source.dispatchEvent(new Event('open'))
  source.emit('murmur.connected', { connection_id: 'a'.repeat(32), protocol: 1, control: 'key' }, '')
  source.emit('murmur.attached', {}, '1-0')
  const subscribed = vi.fn()
  instance.channel('other').subscribed(subscribed)
  await vi.advanceTimersByTimeAsync(0)
  expect(subscribed).toHaveBeenCalledOnce()
  expect(instance.connectionStatus()).toBe('connected')
  expect(status.mock.calls).toEqual([['connecting'], ['connected']])
})

it('reports reconnecting and connected across a watchdog retry', async () => {
  const instance = echo({ heartbeatTimeoutMs: 25, retryJitter: 0 })
  instance.channel('news')
  const first = await connection()
  first.dispatchEvent(new Event('open'))
  expect(instance.connectionStatus()).toBe('connected')
  await wait(25)
  expect(instance.connectionStatus()).toBe('reconnecting')
  await wait(10)
  const second = await connection(1)
  second.dispatchEvent(new Event('open'))
  expect(instance.connectionStatus()).toBe('connected')
})

it('joins and leaves a presence channel with Echo member payloads', async () => {
  const instance = echo()
  const here = vi.fn()
  const joining = vi.fn()
  const leaving = vi.fn()
  const error = vi.fn()
  const ordinary = vi.fn()
  instance.join('orders').here(here).joining(joining).leaving(leaving).error(error).listen('.updated', ordinary)
  const source = await connection()
  const topic = 'presence-orders'
  expect(topicsOf(source)).toEqual([topic])
  source.emit('murmur.connected', { connection_id: 'a'.repeat(32), protocol: 1, capabilities: ['presence'] }, '')
  source.emit('murmur.presence.members', {
    topic, position: null, part: 0, members: [{ id: 'a', info: { name: 'Alice' } }],
  }, '')
  source.emit('murmur.presence.joined', { topic, data: { id: 'b' } }, '1-0')
  source.emit('murmur.presence.left', { topic, data: { id: 'a' } }, '2-0')
  source.emit('murmur.presence.failed', { topic, reason: 'full' }, '')
  source.emit('updated', { topic, data: 42 }, '3-0')
  expect(here).toHaveBeenCalledExactlyOnceWith([{ name: 'Alice' }])
  expect(joining).toHaveBeenCalledExactlyOnceWith({ id: 'b' })
  expect(joining.mock.calls[0]?.[0]).toStrictEqual({ id: 'b' })
  expect(leaving).toHaveBeenCalledExactlyOnceWith({ name: 'Alice' })
  expect(error).toHaveBeenCalledExactlyOnceWith({ reason: 'full' })
  expect(ordinary).toHaveBeenCalledExactlyOnceWith(42)
  instance.leave('orders')
  expect(connectorOf(instance).murmur.stats().channels).toBe(0)
})

it('reuses presence aliases and maps primitive and array info before leaving', async () => {
  const instance = echo()
  const connector = connectorOf(instance)
  const alias = instance.channel('presence-orders')
  const joining = vi.fn()
  const joined = connector.join('orders').joining(joining)
  expect(alias).toBe(joined)
  expect(connector.presenceChannel('orders')).toBe(joined)
  const source = await connection()
  const topic = 'presence-orders'
  source.emit('murmur.connected', { connection_id: 'a'.repeat(32), protocol: 1, capabilities: ['presence'] }, '')
  source.emit('murmur.presence.members', { topic, position: '1-0', part: 0, members: [] }, '')
  source.emit('murmur.presence.joined', { topic, data: { id: 'a', info: 'Alice' } }, '2-0')
  source.emit('murmur.presence.joined', { topic, data: { id: 'b', info: ['Bob'] } }, '3-0')
  source.emit('murmur.presence.joined', { topic, data: { id: 'c', info: { name: 'Carol' } } }, '4-0')
  expect(joining.mock.calls).toEqual([[{ id: 'a', info: 'Alice' }], [{ id: 'b', info: ['Bob'] }], [{ name: 'Carol' }]])
  const here = vi.fn()
  joined.here(here).leave()
  joined.here(here)
  await flush()
  expect(here).not.toHaveBeenCalled()
  expect(connector.murmur.stats().channels).toBe(0)
})

it('always prefixes Echo whisper names and stops every callback for the name', async () => {
  const send = vi.fn<typeof fetch>(async () => new Response(null, { status: 202 }))
  const channel = echo({ streamFetch: send }).private('orders')
  const first = vi.fn()
  const second = vi.fn()
  channel.listenForWhisper('client-x', first).listenForWhisper('client-x', second)
  const source = await connection()
  source.emit('murmur.connected', {
    connection_id: 'a'.repeat(32), protocol: 1, control: 'echo-control', capabilities: ['whisper'],
  }, '')
  source.emit('murmur.attached', {}, '')
  channel.whisper('client-x', {})
  expect(JSON.parse(String(send.mock.calls[0]?.[1]?.body)).event).toBe('client-client-x')
  const envelope = { topic: 'private-orders', data: 12, whisper: true }
  source.emit('client-x', { ...envelope, data: 11 }, '')
  source.emit('client-client-x', envelope, '')
  channel.stopListeningForWhisper('client-x')
  source.emit('client-client-x', envelope, '')
  expect(first).toHaveBeenCalledExactlyOnceWith(12)
  expect(second).toHaveBeenCalledExactlyOnceWith(12)
})

it('removes only the selected Echo whisper callback for a prefixed name', async () => {
  const channel = echo().private('orders')
  const removed = vi.fn()
  const remaining = vi.fn()
  channel.listenForWhisper('client-x', removed).listenForWhisper('client-x', remaining)
  channel.stopListeningForWhisper('client-x', removed)
  const source = await connection()
  source.emit('client-client-x', { topic: 'private-orders', data: 'typing', whisper: true }, '')
  expect(removed).not.toHaveBeenCalled()
  expect(remaining).toHaveBeenCalledExactlyOnceWith('typing')
})
