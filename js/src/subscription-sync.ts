import { retryAfterDelay } from './retry-after.js'

/** The result of one subscription change request. @internal */
export type ChangeOutcome =
  | {
    /** The requested state was applied. */
    kind: 'applied'
    /** The active topics. */
    topics: string[]
    /** Private topics that lacked coverage. */
    denied: string[]
    /** The expiration of private coverage in Unix seconds. */
    expiresAt: number | null
    /** The replay cursor at which the change took effect. */
    position: string | null
  }
  | {
    /** A newer revision has already been applied. */
    kind: 'stale'
    /** The server's applied revision. */
    rev: number
  }
  | {
    /** Authorization must be refreshed before retrying. */
    kind: 'invalid_token'
  }
  | {
    /** The server rate limited the change. */
    kind: 'retry'
    /** The minimum wait before sending another change. */
    delayMs: number
  }
  | {
    /** The change could not be applied on this stream. */
    kind: 'reconnect'
    /** Whether the endpoint rejected the request origin. */
    originRejected?: true
    /** Whether the request failed at the network or timed out. */
    transportFailed?: true
  }

/** Configures the control request. */
type SubscriptionSyncOptions = {
  /** Fetch implementation shared with the stream. */
  fetch: typeof fetch
  /** The stream endpoint. */
  url: string
  /** Deadline for both response headers and body. */
  timeoutMs: number
  /** Browser credential mode. */
  credentials: RequestCredentials
}

/** Checks a decoded list of topics. */
function isTopicList(value: unknown): value is string[] {
  return Array.isArray(value) && value.every(topic => typeof topic === 'string')
}

/** Waits before retrying a rate-limited request, until the session closes. @internal */
export async function waitForSubscriptionRetry(delayMs: number, signal: AbortSignal): Promise<void> {
  const deadline = Date.now() + delayMs
  while (!signal.aborted && Date.now() < deadline) {
    await new Promise<void>(resolve => {
      const done = () => {
        clearTimeout(timer)
        signal.removeEventListener('abort', done)
        resolve()
      }
      const timer = setTimeout(done, Math.min(deadline - Date.now(), 2 ** 31 - 1))
      signal.addEventListener('abort', done, { once: true })
    })
  }
}

/** Sends declarative changes and tracks the revision of the current stream. @internal */
export class SubscriptionSync {
  /** The current stream's credential. */
  private control?: string

  /** The next revision to send on the stream. */
  private revision = 1

  /** Identifies the current reset even if a credential is reused. */
  private generation = 0

  /** Stores the stream request settings. */
  public constructor(private readonly options: SubscriptionSyncOptions) {}

  /** Starts revision tracking for another stream. */
  public reset(control: string | undefined): void {
    this.control = control
    this.revision = 1
    this.generation++
  }

  /** Whether the current stream announced a credential. */
  public get available(): boolean {
    return Boolean(this.control)
  }

  /** Sends one ephemeral client event using the current stream credential. */
  public async whisper(topic: string, event: string, data: unknown, signal?: AbortSignal): Promise<boolean> {
    if (!this.control || signal?.aborted) return false
    const controller = new AbortController()
    const timer = setTimeout(() => controller.abort(), Math.min(this.options.timeoutMs, 2 ** 31 - 1))
    const generation = this.generation
    const abort = () => controller.abort()
    signal?.addEventListener('abort', abort, { once: true })
    try {
      const url = this.controlUrl('whisper')
      const cancelled = new Promise<boolean>(resolve => {
        controller.signal.addEventListener('abort', () => resolve(false), { once: true })
      })
      const sent = this.options.fetch(url, {
        method: 'POST',
        headers: { Authorization: 'Bearer ' + this.control, 'Content-Type': 'application/json' },
        credentials: this.options.credentials,
        cache: 'no-store',
        body: JSON.stringify({ topic, event, data }),
        signal: controller.signal,
      }).then(response => {
        void response.body?.cancel().catch(() => {})
        return generation === this.generation && response.status === 202
      })
      return await Promise.race([sent, cancelled])
    } catch {
      return false
    } finally {
      clearTimeout(timer)
      signal?.removeEventListener('abort', abort)
    }
  }

  private controlUrl(endpoint: string): string {
    const url = new URL(this.options.url, globalThis.location?.href)
    url.pathname = url.pathname.replace(/\/$/, '') + '/' + endpoint
    for (const field of ['topics', 'token', 'connection', 'lastEventId', 'fresh']) url.searchParams.delete(field)
    return url.href
  }

  /** Sends one change and classifies the response, including timeout and cancellation. */
  public async send(topics: string[], tokens: string[], signal: AbortSignal): Promise<ChangeOutcome> {
    const reconnect = { kind: 'reconnect' } as const
    const transportFailure = { kind: 'reconnect', transportFailed: true } as const
    if (!this.control || signal.aborted) return reconnect

    const controller = new AbortController()
    const abort = () => controller.abort()
    const generation = this.generation
    const timer = setTimeout(abort, Math.min(this.options.timeoutMs, 2 ** 31 - 1))
    signal.addEventListener('abort', abort, { once: true })
    try {
      const url = this.controlUrl('subscriptions')
      const cancelled = new Promise<ChangeOutcome>(resolve => {
        controller.signal.addEventListener('abort', () => resolve(signal.aborted ? reconnect : transportFailure), { once: true })
      })
      const fetch = this.options.fetch
      const result = fetch(url, {
        method: 'POST',
        headers: { Authorization: 'Bearer ' + this.control, 'Content-Type': 'application/json' },
        credentials: this.options.credentials,
        cache: 'no-store',
        body: JSON.stringify({ rev: this.revision++, topics, tokens }),
        signal: controller.signal,
      }).then(response => this.classify(response, controller.signal))
      const outcome = await Promise.race([result, cancelled])
      if (outcome.kind === 'stale' && generation === this.generation && !controller.signal.aborted) {
        this.revision = Math.max(this.revision, outcome.rev + 1)
      }
      return outcome
    } catch {
      return signal.aborted ? reconnect : transportFailure
    } finally {
      clearTimeout(timer)
      signal.removeEventListener('abort', abort)
    }
  }

  /** Maps HTTP answers to the next client action. */
  private async classify(response: Response, signal: AbortSignal): Promise<ChangeOutcome> {
    if (signal.aborted) {
      void response.body?.cancel().catch(() => {})
      return { kind: 'reconnect' }
    }
    if (![200, 403, 409].includes(response.status)) {
      void response.body?.cancel().catch(() => {})
      if (response.status === 422) return { kind: 'invalid_token' }
      if (response.status === 429) {
        const delay = retryAfterDelay(response.headers.get('Retry-After'))
        return { kind: 'retry', delayMs: delay > 0 ? Math.min(delay, 60_000) : 1000 }
      }
      return { kind: 'reconnect' }
    }

    const json = await this.readReply(response, signal)
    if (json === undefined) return { kind: 'reconnect' }
    let reply: unknown
    try {
      reply = JSON.parse(json)
    } catch {
      return { kind: 'reconnect' }
    }
    if (reply === null || typeof reply !== 'object') return { kind: 'reconnect' }
    const body = reply as Record<string, unknown>
    if (response.status === 403 && body.error === 'origin_not_allowed') {
      return { kind: 'reconnect', originRejected: true }
    }
    if (response.status === 409 && body.error === 'stale_revision' &&
      typeof body.rev === 'number' && Number.isSafeInteger(body.rev) && body.rev > 0 && body.rev < Number.MAX_SAFE_INTEGER) {
      return { kind: 'stale', rev: body.rev }
    }
    if (response.status === 200 && isTopicList(body.topics) && isTopicList(body.denied) &&
      (body.expires_at === null || (typeof body.expires_at === 'number' && Number.isFinite(body.expires_at))) &&
      (body.position === null || (typeof body.position === 'string' && /^[0-9]{1,18}-[0-9]{1,18}$/.test(body.position)))) {
      return { kind: 'applied', topics: body.topics, denied: body.denied, expiresAt: body.expires_at, position: body.position }
    }
    return { kind: 'reconnect' }
  }

  /** Reads the bounded reply while allowing cancellation even with an injected fetch. */
  private async readReply(response: Response, signal: AbortSignal): Promise<string | undefined> {
    const reader = response.body?.getReader()
    if (!reader) return undefined
    const cancel = () => { void reader.cancel().catch(() => {}) }
    signal.addEventListener('abort', cancel, { once: true })
    try {
      const decoder = new TextDecoder()
      let json = ''
      let bytes = 0
      while (!signal.aborted) {
        const { done, value } = await reader.read()
        if (done) return signal.aborted ? undefined : json + decoder.decode()
        bytes += value.byteLength
        if (bytes > 64 * 1024) {
          cancel()
          return undefined
        }
        json += decoder.decode(value, { stream: true })
      }
    } finally {
      signal.removeEventListener('abort', cancel)
      reader.releaseLock()
    }
  }
}
