/** The source operations used by the transport. */
export interface StreamSource {
  /** Registers a stream event listener. */
  addEventListener(type: string, listener: (event: Event) => void): void
  /** Removes a stream event listener. */
  removeEventListener(type: string, listener: (event: Event) => void): void
  /** Stops the stream. */
  close(): void
}

/** The wire transport used by an attempt. */
export type StreamKind = 'fetch' | 'eventsource'

/** A prepared connection attempt. */
export type StreamAttempt = {
  /** The destination URL. */
  url: string
  /** The source kind. */
  kind: StreamKind
  /** Opens the prepared stream. */
  open: () => StreamSource
}

/** Prepares a native or injected EventSource connection. @internal */
export function eventSourceAttempt(url: string, source: typeof EventSource | undefined, withCredentials: boolean): StreamAttempt {
  return {
    url,
    kind: 'eventsource',
    open: () => {
      const EventSource = source ?? globalThis.EventSource
      return withCredentials ? new EventSource(url, { withCredentials: true }) : new EventSource(url)
    },
  }
}

/** The current source and the listeners registered on it. */
type Connection = {
  /** The active event source. */
  source: StreamSource
  /** Whether the source has opened. */
  opened: boolean
  /** The wall-clock time of the last received activity. */
  lastActivity: number
  /** The advertised heartbeat interval, in milliseconds. */
  heartbeatMs?: number
  /** Whether the server has acknowledged attachment. */
  attached: boolean
  /** Whether an event advanced the cursor before attachment. */
  replayed: boolean
  /** Handles a successful connection. */
  open: (event: Event) => void
  /** Handles a failed connection. */
  error: (event: Event) => void
  /** Handles a named stream message. */
  message: (event: Event) => void
}

/** Configures the delay between connection attempts. */
export interface RetryOptions {
  /** The base delay before the first retry, in milliseconds. */
  retryMs: number

  /** The maximum base delay before jitter, in milliseconds. */
  maxRetryMs: number

  /** The maximum fraction of the base delay added as jitter on each retry. */
  retryJitter: number
}

/** Rejects invalid values or combinations of retry options. */
export function validateRetryOptions({ retryMs, maxRetryMs, retryJitter }: RetryOptions): void {
  if (!Number.isFinite(retryMs) || retryMs <= 0) {
    throw new RangeError('retryMs must be finite and greater than zero')
  }
  if (!Number.isFinite(maxRetryMs) || maxRetryMs < retryMs) {
    throw new RangeError('maxRetryMs must be finite and greater than or equal to retryMs')
  }
  if (!Number.isFinite(retryJitter) || retryJitter < 0 || retryJitter > 1) {
    throw new RangeError('retryJitter must be finite and between 0 and 1')
  }
}

/** Carries a minimum delay requested by the endpoint for a failed attempt. */
export class RetryAfterError extends Error {
  /** Records the retry delay and the original failure. */
  public constructor(public readonly delayMs: number, cause: unknown) {
    super('Murmur connection attempt must wait before retrying', { cause })
  }
}

/** Checks whether an event carries a stream payload. */
function isMessage(event: Event): event is Event & { data: string; lastEventId?: unknown } {
  return typeof event === 'object' && event !== null && 'data' in event && typeof event.data === 'string'
}

/** Matches the protocol's complete event ID format. */
const eventIdPattern = /^[0-9]{1,18}-[0-9]{1,18}(?![\s\S])/

/** Reads a valid replay cursor from an absolute or relative URL. */
export function readRequestedCursor(url: string): string | undefined {
  const fragment = url.indexOf('#')
  const address = fragment === -1 ? url : url.slice(0, fragment)
  const query = address.indexOf('?')
  const cursor = query === -1 ? undefined : new URLSearchParams(address.slice(query)).getAll('lastEventId').at(-1)
  return cursor !== undefined && eventIdPattern.test(cursor) ? cursor : undefined
}

/** Compares valid event IDs numerically without losing decimal precision. */
export function isLaterEventId(candidate: string, cursor: string): boolean {
  const candidateSeparator = candidate.indexOf('-')
  const cursorSeparator = cursor.indexOf('-')
  const candidateTime = BigInt(candidate.slice(0, candidateSeparator))
  const cursorTime = BigInt(cursor.slice(0, cursorSeparator))
  if (candidateTime !== cursorTime) {
    return candidateTime > cursorTime
  }
  return BigInt(candidate.slice(candidateSeparator + 1)) > BigInt(cursor.slice(cursorSeparator + 1))
}

/** Owns the stream source lifecycle, retry timer and replay cursor. */
export class Transport {
  /** The current connection and its registered listeners. */
  protected connection?: Connection

  /** The controller for URL preparation on the current attempt. */
  protected pending?: AbortController

  /** The time scheduled for the next attempt. */
  protected retryTimer?: ReturnType<typeof setTimeout>

  /** The earliest retry allowed by the server. */
  protected retryNotBefore = 0

  /** The active stream's inactivity deadline. */
  protected watchdog?: ReturnType<typeof setTimeout>

  /** The number of failures since the last attach marker. */
  protected failures = 0

  /** The latest replay position acknowledged by the server or an application event. */
  protected lastEventId?: string

  /** The wire events that the connection should listen for. */
  protected events = new Set(['murmur.gap', 'murmur.connected', 'murmur.attached', 'murmur.heartbeat'])

  /** Creates a transport that prepares a fresh URL for every attempt. */
  public constructor(
    protected readonly retryOptions: RetryOptions,
    protected readonly prepare: (signal: AbortSignal, lastEventId: string | undefined) => StreamAttempt | undefined | Promise<StreamAttempt | undefined>,
    protected readonly onMessage: (event: string, data: string, id?: string) => void,
    protected readonly onStatus: (event: 'connected' | 'disconnected', madeProgress: boolean, kind?: StreamKind) => void,
    protected readonly onPreOpenError?: (
      url: string, status: number | undefined, code: string | undefined, kind: StreamKind, openingThrew: boolean,
    ) => void | 'switch' | 'stop',
    protected readonly initialCursor?: string,
    protected readonly heartbeatTimeoutMs?: number | false,
    protected readonly onStale?: () => void,
    protected readonly onHeartbeat?: () => void,
  ) {}

  /** Reports whether the active source has opened. */
  public get connected(): boolean {
    return this.connection?.opened ?? false
  }

  /** Returns the cursor used when opening the next source. */
  public get replayCursor(): string | undefined {
    return this.lastEventId ?? this.initialCursor
  }

  /** Seeds a replacement leader before its first attempt. */
  public seedReplayCursor(cursor?: string): void {
    this.lastEventId = cursor
  }

  /** Replaces the active connection with a new attempt. */
  public connect(): void {
    this.close()
    void this.open()
  }

  /** Checks elapsed time and bypasses backoff when connectivity may have returned. */
  public wake(online: boolean): void {
    const connection = this.connection
    if (connection?.opened && this.heartbeatTimeoutMs !== false) {
      const timeout = online ? this.onlineTimeout(connection) : this.watchdogTimeout(connection)
      if (timeout !== undefined && Date.now() - connection.lastActivity >= timeout) {
        this.failStale()
      }
    }
    if (this.retryTimer !== undefined) {
      const notBefore = this.retryNotBefore
      this.close()
      if (Date.now() < notBefore) {
        this.scheduleRetry(notBefore)
      } else {
        void this.open()
      }
    }
  }

  /** Updates named listeners on the active connection and future attempts. */
  public setEvents(events: Set<string>): void {
    events.add('murmur.gap')
    events.add('murmur.connected')
    events.add('murmur.attached')
    events.add('murmur.heartbeat')
    const connection = this.connection
    if (connection) {
      const { source, message } = connection
      for (const event of this.events) {
        if (!events.has(event)) {
          source.removeEventListener(event, message)
        }
      }
      for (const event of events) {
        if (!this.events.has(event)) {
          source.addEventListener(event, message)
        }
      }
    }
    this.events = events
  }

  /** Cancels work that could open a connection for obsolete subscriptions. */
  public cancelPending(): void {
    this.pending?.abort()
    this.pending = undefined
    if (this.retryTimer !== undefined) {
      clearTimeout(this.retryTimer)
      this.retryTimer = undefined
    }
  }

  /** Stops the active connection and removes its listeners. */
  public close(): void {
    this.cancelPending()
    clearTimeout(this.watchdog)
    this.watchdog = undefined
    const connection = this.connection
    if (!connection) {
      return
    }

    this.connection = undefined
    const { source, open, error, message } = connection
    source.removeEventListener('open', open)
    source.removeEventListener('error', error)
    for (const event of this.events) {
      source.removeEventListener(event, message)
    }
    source.close()
  }

  /** Opens a stream, allowing at most one immediate transport switch per retry cycle. */
  protected async open(allowSwitch = true): Promise<void> {
    this.retryNotBefore = 0
    const attempt = new AbortController()
    this.pending = attempt
    try {
      const prepared = await this.prepare(attempt.signal, this.lastEventId)
      if (attempt.signal.aborted || prepared === undefined) {
        return
      }

      let source: StreamSource
      try {
        source = prepared.open()
      } catch (error) {
        if (prepared.kind !== 'fetch') throw error
        this.handlePreOpenFailure(prepared.url, undefined, undefined, prepared.kind, allowSwitch, undefined, true)
        return
      }
      this.attach(source, prepared.url, prepared.kind, allowSwitch)
    } catch (error) {
      if (!attempt.signal.aborted) {
        this.handleFailure(error instanceof RetryAfterError ? error.delayMs : undefined)
      }
    } finally {
      if (this.pending === attempt) {
        this.pending = undefined
      }
    }
  }

  /** Binds listeners to the active source, including polyfills without currentTarget. */
  protected attach(source: StreamSource, url: string, kind: StreamKind, allowSwitch: boolean): void {
    const connection: Connection = {
      source,
      opened: false,
      lastActivity: 0,
      attached: false,
      replayed: false,
      open: event => {
        if (this.connection === connection && !isMessage(event)) {
          connection.opened = true
          this.recordActivity(connection)
          this.onStatus('connected', connection.attached || connection.replayed, kind)
        }
      },
      error: event => {
        if (this.connection === connection && !isMessage(event)) {
          const delay = 'retryAfterMs' in event && typeof event.retryAfterMs === 'number' ? event.retryAfterMs : undefined
          if (!connection.opened && !connection.attached) {
            const status = 'status' in event && typeof event.status === 'number' ? event.status
              : 'code' in event && typeof event.code === 'number' ? event.code
                : undefined
            const code = 'code' in event && typeof event.code === 'string' ? event.code : undefined
            this.handlePreOpenFailure(url, status, code, kind, allowSwitch, delay)
          } else {
            this.handleFailure(delay)
          }
        }
      },
      message: event => {
        if (this.connection === connection && isMessage(event)) {
          this.receive(connection, event.type, event.data, event.lastEventId)
        }
      },
    }
    this.connection = connection
    source.addEventListener('open', connection.open)
    source.addEventListener('error', connection.error)
    for (const event of this.events) {
      source.addEventListener(event, connection.message)
    }
  }

  /** Applies the client's pre-open decision before scheduling ordinary backoff. */
  protected handlePreOpenFailure(
    url: string,
    status: number | undefined,
    code: string | undefined,
    kind: StreamKind,
    allowSwitch: boolean,
    delay?: number,
    openingThrew = false,
  ): void {
    const decision = this.onPreOpenError?.(url, status, code, kind, openingThrew)
    if (decision === 'stop') {
      this.close()
    } else if (decision === 'switch' && allowSwitch) {
      this.close()
      void this.open(false)
    } else {
      this.handleFailure(delay)
    }
  }

  /** Schedules a replacement connection with capped exponential backoff and jitter. */
  protected retry(minimumDelay = 0): void {
    const { retryMs, maxRetryMs, retryJitter } = this.retryOptions
    let delay = Math.min(retryMs * 2 ** (this.failures - 1), maxRetryMs)
    if (retryJitter !== 0) {
      delay += delay * retryJitter * Math.random()
    }
    const now = Date.now()
    this.retryNotBefore = now + Math.min(minimumDelay, maxRetryMs)
    this.scheduleRetry(Math.max(now + delay, this.retryNotBefore))
  }

  /** Rechecks the retry deadline when the platform timer wakes. */
  protected scheduleRetry(deadline: number): void {
    this.retryTimer = setTimeout(() => {
      this.retryTimer = undefined
      if (Date.now() < deadline) {
        this.scheduleRetry(deadline)
      } else {
        void this.open()
      }
    }, Math.min(deadline - Date.now(), 2_147_483_647))
  }

  /** Closes the failed connection, schedules a retry, and reports the failure. */
  protected handleFailure(minimumDelay?: number): void {
    const connection = this.connection
    const madeProgress = connection !== undefined && (connection.attached || connection.replayed)
    this.close()
    this.failures++
    this.retry(minimumDelay)
    this.onStatus('disconnected', madeProgress)
  }

  /** Reads the optional heartbeat interval from the server announcement. */
  protected readHeartbeat(data: string): number | undefined {
    try {
      const announcement = JSON.parse(data)
      const interval = announcement?.heartbeat
      if (typeof interval === 'number' && interval > 0 && Number.isFinite(interval * 2000)) {
        return interval * 1000
      }
    } catch {
      return undefined
    }
    return undefined
  }

  /** Allows one advertised interval plus five seconds on network recovery, or a longer configured timeout. */
  protected onlineTimeout(connection: Connection): number | undefined {
    if (connection.heartbeatMs === undefined) {
      return undefined
    }
    const timeout = connection.heartbeatMs + 5000
    return typeof this.heartbeatTimeoutMs === 'number' ? Math.max(timeout, this.heartbeatTimeoutMs) : timeout
  }

  /** Resolves the inactivity timeout for the current stream. */
  protected watchdogTimeout(connection: Connection): number | undefined {
    if (this.heartbeatTimeoutMs !== undefined) {
      return this.heartbeatTimeoutMs === false ? undefined : this.heartbeatTimeoutMs
    }
    return connection.heartbeatMs === undefined ? undefined : connection.heartbeatMs * 2 + 5000
  }

  /** Refreshes the inactivity deadline for an open stream. */
  protected recordActivity(connection: Connection): void {
    connection.lastActivity = Date.now()
    if (connection.opened && this.watchdog === undefined) {
      const timeout = this.watchdogTimeout(connection)
      if (timeout !== undefined) {
        this.scheduleWatchdog(connection, timeout)
      }
    }
  }

  /** Rechecks the deadline when the platform timer wakes. */
  protected scheduleWatchdog(connection: Connection, delay: number): void {
    this.watchdog = setTimeout(() => {
      this.watchdog = undefined
      const timeout = this.watchdogTimeout(connection)
      if (timeout === undefined) return
      const remaining = timeout - (Date.now() - connection.lastActivity)
      if (remaining > 0) {
        this.scheduleWatchdog(connection, remaining)
      } else {
        this.failStale()
      }
    }, Math.min(delay, 2_147_483_647))
  }

  /** Treats inactivity as an ordinary retryable stream failure. */
  protected failStale(): void {
    this.onStale?.()
    this.handleFailure()
  }

  /** Captures the resume cursor and dispatches named stream data. */
  protected receive(connection: Connection, event: string, data: string, lastEventId: unknown): void {
    if (event === 'murmur.connected') {
      connection.heartbeatMs = this.readHeartbeat(data)
    }
    this.recordActivity(connection)
    const id = typeof lastEventId === 'string' && eventIdPattern.test(lastEventId) ? lastEventId : undefined
    if (event === 'murmur.heartbeat') {
      if (connection.attached && id !== undefined) {
        this.lastEventId = id
        this.onMessage(event, data, id)
      } else {
        this.onHeartbeat?.()
      }
      return
    }
    if (event === 'murmur.attached') {
      connection.attached = true
      this.failures = 0
    }
    if (id !== undefined && event !== 'murmur.gap' && event !== 'murmur.connected') {
      if (!connection.attached && !connection.replayed) {
        const cursor = this.replayCursor
        connection.replayed = cursor === undefined || isLaterEventId(id, cursor)
      }
      this.lastEventId = id
    }
    this.onMessage(event, data, id)
  }
}
