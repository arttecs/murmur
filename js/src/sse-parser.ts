/** A complete SSE message. @internal */
type SseMessage = {
  /** The event name. */
  type: string
  /** The joined data fields. */
  data: string
  /** The current event ID buffer. */
  lastEventId: string
}

/** Parses decoded SSE text incrementally. @internal */
export class SseParser {
  /** The incomplete line from the previous chunk. */
  private line = ''
  /** Whether to ignore LF immediately after CR. */
  private afterCR = false
  /** Whether the stream has supplied its first character. */
  private started = false
  /** The data lines of the current event. */
  private data: string[] = []
  /** The name of the current event. */
  private event = ''
  /** The sticky ID buffer. */
  private lastEventId = ''

  /** Registers callbacks for complete messages and retry fields. */
  public constructor(
    private readonly onEvent: (event: SseMessage) => void,
    private readonly onRetry?: (milliseconds: number) => void,
  ) {}

  /** Processes complete lines and preserves the remainder for the next chunk. */
  public push(text: string): void {
    if (!this.started && text.length > 0) {
      this.started = true
      if (text.startsWith('\uFEFF')) text = text.slice(1)
    }

    let start = 0
    for (let index = 0; index < text.length; index++) {
      const character = text[index]
      if (this.afterCR) {
        this.afterCR = false
        if (character === '\n') {
          start = index + 1
          continue
        }
      }
      if (character === '\r' || character === '\n') {
        this.afterCR = character === '\r'
        const line = this.line + text.slice(start, index)
        this.line = ''
        start = index + 1
        this.receiveLine(line)
      }
    }
    this.line += text.slice(start)
  }

  /** Applies one field or dispatches a complete event at a blank line. */
  private receiveLine(line: string): void {
    if (line === '') {
      const data = this.data
      const type = this.event || 'message'
      this.data = []
      this.event = ''
      if (data.length > 0) this.onEvent({ type, data: data.join('\n'), lastEventId: this.lastEventId })
      return
    }
    const colon = line.indexOf(':')
    const field = colon === -1 ? line : line.slice(0, colon)
    const value = colon === -1 ? '' : line.slice(colon + (line[colon + 1] === ' ' ? 2 : 1))
    switch (field) {
      case 'data':
        this.data.push(value)
        break
      case 'event':
        this.event = value
        break
      case 'id':
        if (!value.includes('\0')) this.lastEventId = value
        break
      case 'retry':
        if (/^[0-9]+$/.test(value)) this.onRetry?.(Number(value))
        break
    }
  }
}
