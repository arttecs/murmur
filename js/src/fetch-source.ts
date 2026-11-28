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
export class FetchSource {
  /** Aborts the request and suppresses further events. */
  private readonly controller = new AbortController()
  /** The reader held for the current response. */
  private reader?: ReadableStreamDefaultReader<Uint8Array>
  /** Registered callbacks keyed by SSE event name. */
  private readonly listeners = new Map<string, Set<(event: Event) => void>>()

  /** Starts the request after listeners can be registered. */
  public constructor(url: string, init: FetchSourceInit) {
    queueMicrotask(() => {
      if (!this.controller.signal.aborted) void this.run(url, init)
    })
  }

  /** Registers a callback for a stream event. */
  public addEventListener(type: string, listener: (event: Event) => void): void {
    const listeners = this.listeners.get(type) ?? new Set()
    listeners.add(listener)
    this.listeners.set(type, listeners)
  }

  /** Removes a callback for a stream event. */
  public removeEventListener(type: string, listener: (event: Event) => void): void {
    const listeners = this.listeners.get(type)
    listeners?.delete(listener)
    if (listeners?.size === 0) this.listeners.delete(type)
  }

  /** Delivers an event to the current listeners unless the stream was closed. */
  private dispatchEvent(event: Event): void {
    const listeners = this.listeners.get(event.type)
    if (!listeners) return
    for (const listener of [...listeners]) {
      if (this.controller.signal.aborted) break
      if (listeners.has(listener)) listener(event)
    }
  }

  /** Aborts the request and closes the response reader. */
  public close(): void {
    this.controller.abort()
    this.listeners.clear()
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
          body = await this.readErrorBody(response.body)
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
      })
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
      this.fail({})
      return
    }
    this.fail({})
  }

  /** Reads a bounded JSON error prefix and cancels a stalled response. */
  private async readErrorBody(body: ReadableStream<Uint8Array> | null): Promise<unknown> {
    if (!body) return undefined
    const reader = body.getReader()
    this.reader = reader
    const bytes = new Uint8Array(1024)
    let length = 0
    const timeout = setTimeout(() => { void reader.cancel().catch(() => {}) }, 1000)
    try {
      while (length < bytes.length) {
        const { done, value } = await reader.read()
        if (done) break
        const chunk = value.subarray(0, bytes.length - length)
        bytes.set(chunk, length)
        length += chunk.length
      }
      return JSON.parse(new TextDecoder().decode(bytes.subarray(0, length)))
    } catch {
      return undefined
    } finally {
      clearTimeout(timeout)
      this.reader = undefined
      void reader.cancel().catch(() => {})
      reader.releaseLock()
    }
  }

  /** Emits a single terminal failure unless the caller closed the source. */
  private fail(details: { status?: number; code?: string; retryAfterMs?: number }): void {
    if (!this.controller.signal.aborted) {
      this.dispatchEvent(Object.assign(new Event('error'), details))
    }
  }
}
