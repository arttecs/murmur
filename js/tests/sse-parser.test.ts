import { expect, it } from 'vitest'
import { SseParser } from '../src/sse-parser.js'

it.each(['\n', '\r', '\r\n'])('parses fields with %j line endings', ending => {
  const events: unknown[] = []
  const parser = new SseParser(event => events.push(event))
  parser.push(['\uFEFFdata: first', '', ': comment', 'id: 5-0', '', 'unknown: ignored', 'event: murmur.heartbeat', 'data:{}', '', 'id: invalid\0', 'data:a', 'data', 'data: b', '', ''].join(ending))
  expect(events).toEqual([
    { type: 'message', data: 'first', lastEventId: '' },
    { type: 'murmur.heartbeat', data: '{}', lastEventId: '5-0' },
    { type: 'message', data: 'a\n\nb', lastEventId: '5-0' },
  ])
})

it('handles CRLF split between pushes', () => {
  const events: unknown[] = []
  const parser = new SseParser(event => events.push(event))
  parser.push('data: one\r')
  parser.push('\ndata: two\r\n\r')
  parser.push('\n')
  expect(events).toEqual([{ type: 'message', data: 'one\ntwo', lastEventId: '' }])
})
