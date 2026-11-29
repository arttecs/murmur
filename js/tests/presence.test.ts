import { expect, it, vi } from 'vitest'
import { PresenceChannel } from '../src/presence.js'

function room() {
  const channel = new PresenceChannel('presence-room', '', new Map(), () => {})
  const snapshot = (members: unknown[], position: string | null, part = 0, more = false) =>
    channel.receivePresence('murmur.presence.members', { members, position, part, more })
  const join = (id: string, event: string, info?: unknown) =>
    channel.receivePresence('murmur.presence.joined', { data: { id, info } }, event)
  const left = (id: string, event: string) => channel.receivePresence('murmur.presence.left', { data: { id } }, event)
  return { channel, snapshot, join, left }
}

it('buffers transitions and keeps an empty roster until the first snapshot', () => {
  const { channel, snapshot, join, left } = room()
  const joining = vi.fn()
  const leaving = vi.fn()
  const here = vi.fn()
  channel.here(here).joining(joining).leaving(leaving)
  join('stale', '3-0')
  join('new', '10-2')
  left('unknown', '10-3')
  channel.receivePresence('murmur.presence.failed', { reason: 'full' })
  expect(channel.members()).toEqual([])
  expect(joining).not.toHaveBeenCalled()
  expect(leaving).not.toHaveBeenCalled()
  snapshot([{ id: 'base' }], '9-2')
  expect(here.mock.calls[0]?.[0].map(({ id }: { id: string }) => id)).toEqual(['base', 'new'])
  expect(joining).not.toHaveBeenCalled()
})

it('seeds late here listeners asynchronously and cancels a seed on detach', async () => {
  const { channel, snapshot } = room()
  snapshot([{ id: 'a' }], null)
  const late = vi.fn()
  channel.here(late)
  expect(late).not.toHaveBeenCalled()
  await Promise.resolve()
  expect(late).toHaveBeenCalledExactlyOnceWith([{ id: 'a' }])
  const detached = vi.fn()
  channel.here(detached)
  channel.detach()
  await Promise.resolve()
  expect(detached).not.toHaveBeenCalled()
})

it('uses the stored numeric watermark and ignores a left for an unknown member', () => {
  const { channel, snapshot, join, left } = room()
  const joining = vi.fn()
  const leaving = vi.fn()
  channel.joining(joining).leaving(leaving)
  snapshot([{ id: 'a' }], '9-2')
  join('equal', '9-2')
  join('older', '9-1')
  join('newer', '10-2')
  left('missing', '10-3')
  expect(channel.members().map(({ id }) => id)).toEqual(['a', 'newer'])
  expect(joining).toHaveBeenCalledOnce()
  expect(leaving).not.toHaveBeenCalled()
})

it('replaces changed info with an ordered leave and join on live and snapshot updates', () => {
  const { channel, snapshot, join } = room()
  const events: unknown[] = []
  channel.joining(member => events.push(['join', member.info])).leaving(member => events.push(['left', member.info]))
  const first = { a: [{ x: 1, y: 2 }], b: { n: true } }
  snapshot([{ id: 'a', info: first }], '5-0')
  join('a', '6-0', { b: { n: true }, a: [{ y: 2, x: 1 }] })
  expect(events).toEqual([])
  join('a', '7-0', 'changed')
  expect(events).toEqual([['left', first], ['join', 'changed']])
  events.length = 0
  snapshot([{ id: 'a', info: 'refreshed' }], '7-0')
  expect(events).toEqual([['left', 'changed'], ['join', 'refreshed']])
})

it('applies a null snapshot as-is and evicts the old log tail', () => {
  const { channel, snapshot, join } = room()
  snapshot([], '1-0')
  join('old-log', '8-0')
  snapshot([{ id: 'new-log' }], null)
  expect(channel.members()).toEqual([{ id: 'new-log' }])
  snapshot([], '2-0')
  expect(channel.members()).toEqual([])
})

it('checks series part and position and resets on an invalid first part', () => {
  const { channel, snapshot } = room()
  snapshot([{ id: 'a' }], '1-0', 0, true)
  snapshot([{ id: 'skip' }], '1-0', 2)
  snapshot([{ id: 'wrong' }], '2-0', 1)
  expect(channel.members()).toEqual([])
  snapshot([{ id: 'a', info: 'last' }, { id: 'b' }], '1-0', 1)
  expect(channel.members()).toEqual([{ id: 'a', info: 'last' }, { id: 'b' }])
  snapshot([{ id: 'c' }], '2-0', 0, true)
  snapshot([{ id: 'invalid' }], 'invalid')
  snapshot([{ id: 'd' }], '2-0', 1)
  expect(channel.members()).toEqual([{ id: 'a', info: 'last' }, { id: 'b' }])
})

it('returns copies and isolates callback payloads from the roster', () => {
  const { channel, snapshot, join } = room()
  const mutate = (member: { info?: unknown }) => { (member.info as { x: number }).x = -1 }
  channel.here(members => mutate(members[0]!)).joining(mutate)
  snapshot([{ id: 'a', info: { x: 1 } }], null)
  mutate(channel.members()[0]!)
  join('b', '1-0', { x: 2 })
  expect(channel.members()).toEqual([{ id: 'a', info: { x: 1 } }, { id: 'b', info: { x: 2 } }])
})

it('clears the roster, watermark and tail on denial and validates failure reasons', () => {
  const { channel, snapshot, join } = room()
  const here = vi.fn()
  const errors = vi.fn()
  channel.here(here).presenceError(errors)
  snapshot([], '8-0')
  join('old', '10-0')
  channel.authorizationDenied(403)
  join('fresh', '2-0')
  snapshot([], '1-0')
  expect(here).toHaveBeenCalledTimes(2)
  expect(channel.members().map(({ id }) => id)).toEqual(['fresh'])
  channel.receivePresence('murmur.presence.failed', { reason: 'invalid' })
  expect(errors).not.toHaveBeenCalled()
})

it('evicts by arrival order and replays remaining ids in numeric order', () => {
  const { channel, snapshot, join } = room()
  join('first-arrival', '2000-0')
  for (let id = 1025; id > 0; id--) join(String(id), `${id}-0`)
  snapshot([], '0-0')
  expect(channel.members()).toHaveLength(1024)
  expect(channel.members()[0]?.id).toBe('1')
  expect(channel.members().at(-1)?.id).toBe('1024')
})

it('queues a here callback added inside the initial roster callback exactly once', async () => {
  const { channel, snapshot } = room()
  const late = vi.fn()
  channel.here(() => channel.here(late))
  snapshot([{ id: 'a' }], null)
  expect(late).not.toHaveBeenCalled()
  await Promise.resolve()
  expect(late).toHaveBeenCalledExactlyOnceWith([{ id: 'a' }])
})
