import { retryAfterDelay } from './retry-after.js'
import { SseParser } from './sse-parser.js'

/** Configures a single POST stream request. @internal */
type FetchSourceInit = {
  /** The implementation used to open the stream. */
  fetch: typeof fetch
  /** The JSON request body. */
  body: unknown
  /** The cursor sent in Last-Event-ID. */
  lastEventId?: string
  /** The stream request's credential mode. */
  credentials: RequestCredentials
}

/** A single fetch-backed SSE connection. @internal */
export class FetchSource extends EventTarget {
  /** Aborts the request and suppresses further events. */
  private readonly controller = new AbortController()
  /** The reader held for the current response. */
  private reader?: ReadableStreamDefaultReader<Uint8Array>
  /** The latest retry interval sent in the stream. */
  private retryAfterMs?: number

  /** Starts the request after listeners can be registered. */
  public constructor(url: string, init: FetchSourceInit) {
    super()
    queueMicrotask(() => {
      if (!this.controller.signal.aborted) void this.run(url, init)
    })
  }

  /** Aborts the request and closes the response reader. */
  public close(): void {
    this.controller.abort()
    void this.reader?.cancel().catch(() => {})
  }

  /** Opens the response and emits parsed events until the request ends. */
  private async run(url: string, init: FetchSourceInit): Promise<void> {
    const signal = this.controller.signal
    try {
      const headers = new Headers({ Accept: 'text/event-stream', 'Content-Type': 'application/json' })
      if (init.lastEventId !== undefined) headers.set('Last-Event-ID', init.lastEventId)
      const response = await init.fetch(url, {
        method: 'POST', headers, body: JSON.stringify(init.body), cache: 'no-store',
        credentials: init.credentials, signal,
      })
      if (signal.aborted) {
        await response.body?.cancel()
        return
      }
      const contentType = response.headers.get('Content-Type')?.split(';', 1)[0]?.trim().toLowerCase()
      if (response.status !== 200 || contentType !== 'text/event-stream' || !response.body) {
        const retryAfterMs = retryAfterDelay(response.headers.get('Retry-After'))
        let body: unknown
        if (response.status === 403 || contentType === 'application/json') {
          body = await response.json().catch(() => undefined)
        } else {
          void response.body?.cancel().catch(() => {})
        }
        const code = body && typeof body === 'object' && 'error' in body && typeof body.error === 'string'
          ? body.error : undefined
        this.fail({ status: response.status, code, retryAfterMs })
        return
      }

      const reader = response.body.getReader()
      this.reader = reader
      const decoder = new TextDecoder('utf-8', { ignoreBOM: true })
      const parser = new SseParser(({ type, data, lastEventId }) => {
        if (!signal.aborted) this.dispatchEvent(new MessageEvent(type, { data, lastEventId }))
      }, milliseconds => { this.retryAfterMs = milliseconds })
      try {
        this.dispatchEvent(new Event('open'))
        while (!signal.aborted) {
          const { value, done } = await reader.read()
          if (done) {
            parser.push(decoder.decode())
            break
          }
          parser.push(decoder.decode(value, { stream: true }))
        }
      } finally {
        this.reader = undefined
        reader.releaseLock()
      }
    } catch {
      this.fail({ retryAfterMs: this.retryAfterMs })
      return
    }
    this.fail({ retryAfterMs: this.retryAfterMs })
  }

  /** Emits a single terminal failure unless the caller closed the source. */
  private fail(details: { status?: number; code?: string; retryAfterMs?: number }): void {
    if (!this.controller.signal.aborted) {
      this.dispatchEvent(Object.assign(new Event('error'), details))
    }
  }
}
