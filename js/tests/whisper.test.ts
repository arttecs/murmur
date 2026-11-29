import { afterEach, expect, it, vi } from 'vitest'
import { Murmur } from '../src/index.js'
import { FakeEventSource } from './fake-event-source.js'

const clients: Murmur[] = []

afterEach(() => {
  for (const client of clients.splice(0)) client.close()
  FakeEventSource.instances.length = 0
})

async function open(transport: 'fetch' | 'eventsource', capability = true) {
  const options = { connection_id: 'a'.repeat(32), protocol: 1, control: 'secret-control', capabilities: capability ? ['whisper'] : [] }
  const send = vi.fn<(input: string, init?: RequestInit) => Promise<Response>>(async () => new Response(null, { status: 202 }))
  const opens = vi.fn()
  let stream: ReadableStreamDefaultController<Uint8Array> | undefined
  const encoder = new TextEncoder()
  const frame = (event: string, data: unknown) => {
    if (transport === 'eventsource') FakeEventSource.instances.at(-1)?.emit(event, data, '')
    else stream?.enqueue(encoder.encode('event: ' + event + '\ndata: ' + JSON.stringify(data) + '\n\n'))
  }
  const client = new Murmur({
    url: 'https://events.test/sse?token=hidden',
    transport,
    EventSource: FakeEventSource,
    authorizer: async () => ({ token: 'jwt', expires_at: Date.now() / 1000 + 300 }),
    streamFetch: async (input, init) => {
      if (new URL(String(input)).pathname.endsWith('/whisper')) return send(String(input), init)
      opens()
      return new Response(new ReadableStream({
        start(controller) {
          stream = controller
          frame('murmur.connected', options)
          frame('murmur.attached', {})
        },
      }), { headers: { 'Content-Type': 'text/event-stream' } })
    },
  })
  clients.push(client)
  const publicChannel = client.channel('news')
  const channel = client.presence('room')
  const attached = vi.fn()
  channel.onAttached(attached)
  if (transport === 'eventsource') {
    await vi.waitFor(() => expect(FakeEventSource.instances).toHaveLength(1))
    frame('murmur.connected', options)
    frame('murmur.attached', {})
  }
  await vi.waitFor(() => expect(attached).toHaveBeenCalledOnce())
  return { client, channel, publicChannel, send, frame, opens }
}

it.each(['fetch', 'eventsource'] as const)('sends whispers without retrying failures on %s', async transport => {
  const h = await open(transport)
  expect(() => h.publicChannel.whisper('typing', {})).toThrow(TypeError)
  for (const status of [202, 400, 401, 403, 404, 409, 413, 429, 503]) {
    h.send.mockResolvedValueOnce(new Response(null, { status }))
    expect(await h.channel.whisper('typing', { active: true })).toBe(status === 202)
  }
  h.send.mockRejectedValueOnce(new Error('offline'))
  expect(await h.channel.whisper('client-typing', null)).toBe(false)
  expect(h.send).toHaveBeenCalledTimes(10)
  const [url, request] = h.send.mock.calls[0]!
  expect(url).toBe('https://events.test/sse/whisper')
  expect(request).toMatchObject({ method: 'POST', headers: { Authorization: 'Bearer secret-control' } })
  expect(JSON.parse(String(request?.body))).toEqual({ topic: 'presence-room', event: 'client-typing', data: { active: true } })
  expect(h.opens).toHaveBeenCalledTimes(transport === 'fetch' ? 1 : 0)
  expect(FakeEventSource.instances).toHaveLength(transport === 'fetch' ? 0 : 1)
})

it.each(['fetch', 'eventsource'] as const)('keeps only the newest pending whisper on %s', async transport => {
  const h = await open(transport)
  let finish!: (response: Response) => void
  h.send.mockImplementationOnce(() => new Promise(resolve => { finish = resolve }))
  const first = h.channel.whisper('typing', 1)
  const replaced = h.channel.whisper('typing', 2)
  const last = h.channel.whisper('typing', 3)
  expect(await replaced).toBe(false)
  expect(h.send).toHaveBeenCalledOnce()
  finish(new Response(null, { status: 202 }))
  expect(await first).toBe(true)
  expect(await last).toBe(true)
  expect(JSON.parse(String(h.send.mock.calls[1]?.[1]?.body)).data).toBe(3)
})

it.each(['fetch', 'eventsource'] as const)('does not issue whispers without the capability on %s', async transport => {
  const h = await open(transport, false)
  expect(await h.channel.whisper('typing', 1)).toBe(false)
  expect(h.send).not.toHaveBeenCalled()
})

it.each(['fetch', 'eventsource'] as const)('separates marked whispers and drops pending sends on leave on %s', async transport => {
  const h = await open(transport)
  const listener = vi.fn()
  const ordinary = vi.fn()
  h.channel.listenForWhisper('typing', listener).listen('.client-typing', ordinary)
  const frame = { topic: 'presence-room', data: 1 }
  h.frame('client-typing', frame)
  h.frame('client-typing', { ...frame, data: 2, whisper: true, member: 'alice' })
  await vi.waitFor(() => expect(listener).toHaveBeenCalledExactlyOnceWith(2, { member: 'alice' }))
  expect(ordinary).toHaveBeenCalledExactlyOnceWith(1)
  h.channel.stopListeningForWhisper('typing')
  h.frame('client-typing', { ...frame, data: 3, whisper: true })

  let finish!: (response: Response) => void
  h.send.mockImplementationOnce(() => new Promise(resolve => { finish = resolve }))
  const first = h.channel.whisper('typing', 1)
  const pending = h.channel.whisper('typing', 2)
  h.client.leave('room')
  expect(await pending).toBe(false)
  finish(new Response(null, { status: 202 }))
  await first
  expect(await h.channel.whisper('typing', 3)).toBe(false)
  expect(h.send).toHaveBeenCalledOnce()
  expect(listener).toHaveBeenCalledOnce()
})
