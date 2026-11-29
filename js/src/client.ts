import { TabSharing, type Announcement, type Frame, type Leader, type Outcome, type State, type Topic } from './tab-sharing.js'
import { PresenceChannel, presenceEvents, presencePrefix, type PresenceError } from './presence.js'
import { FetchSource } from './fetch-source.js'
import { retryAfterDelay } from './retry-after.js'
import { Channel, type ChannelListeners } from './channel.js'
import { parseEnvelope } from './envelope.js'
import { invokeListener } from './invoke-listener.js'
import { MurmurStream, type StreamOptions } from './stream.js'
import { SubscriptionSync, waitForSubscriptionRetry } from './subscription-sync.js'
import { eventSourceAttempt, isLaterEventId, RetryAfterError, Transport, type StreamAttempt, type StreamKind, validateRetryOptions, type RetryOptions } from './transport.js'

/** Configures the built-in authorization request. */
export interface AuthOptions {
  /** Extra headers or a provider called before each token request. */
  headers?: Record<string, string> | (() => Record<string, string> | Promise<Record<string, string>>)

  /** The browser's credential mode for the token request. */
  credentials?: RequestCredentials
}

/** A subscription token and its expiration. */
export interface AuthorizationToken {
  /** The token used to authorize the SSE connection. */
  token: string
  /** The token expiration in Unix seconds. */
  expires_at: number
  /** The requested wire topics this custom token covers. Omit for batch-wide coverage. */
  channels?: string[]
}

/** Issues tokens for all or a subset of the requested token-protected topics. */
export type Authorizer = (channels: string[], signal: AbortSignal) => Promise<AuthorizationToken | AuthorizationToken[]>

/** Configures the Murmur client. */
export interface MurmurOptions extends Partial<RetryOptions> {
  /** Shares channel subscriptions across browser tabs using the same key. */
  shareAcrossTabs?: boolean | { key?: string }

  /** The full server-sent events endpoint. */
  url: string

  /** The endpoint that issues tokens for token-protected topics. */
  authEndpoint?: string

  /** Options for the built-in authorization request. */
  auth?: AuthOptions

  /** Replaces the built-in authorization request. */
  authorizer?: Authorizer

  /** The dotted namespace for unqualified event names. */
  namespace?: string

  /** The minimum seconds remaining before a cached token can be reused. */
  tokenRefreshMarginSeconds?: number

  /** The limit on consecutive independent stream attempts without attachment or replay progress. */
  streamMaxFailures?: number

  /** Selects the transport for multiplexed streams. Defaults to auto. */
  transport?: 'auto' | 'fetch' | 'eventsource'

  /** The fetch implementation used for stream and subscription change requests. */
  streamFetch?: typeof fetch

  /** The subscription change request deadline in milliseconds. Defaults to 5000. */
  subscriptionTimeoutMs?: number

  /** The fetch implementation used for authorization requests. */
  fetch?: typeof fetch

  /** The EventSource constructor used for streaming. */
  EventSource?: typeof EventSource

  /** Overrides the inactivity timeout in milliseconds, or disables the watchdog. */
  heartbeatTimeoutMs?: number | false

  /** Suspends the shared connection after this many milliseconds hidden. */
  closeWhenHiddenMs?: number | false

  /** Disables browser network and page lifecycle handling. */
  lifecycle?: false

  /** Sends browser credentials on channel and stream connections. */
  withCredentials?: boolean
}

/** A point-in-time snapshot of the client and its shared connection. */
export interface MurmurStats {
  /** Whether browser tabs coordinate this stream and the role of this tab. */
  sharing: 'off' | 'unsupported' | 'leader' | 'follower'

  /** The number of tabs coordinated by this leader, including itself. */
  tabs?: number

  /** Whether the shared connection is currently open. */
  connected: boolean

  /** The number of times the shared connection opened. */
  connections: number

  /** The number of failed shared connection attempts and unexpected drops. */
  disconnections: number

  /** The number of shared reconnects triggered by inactivity. */
  staleReconnects: number

  /** The number of data events passed to the shared channel dispatch. */
  events: number

  /** The number of gap signals received on the shared connection. */
  gaps: number

  /** The number of token authorization attempts, excluding cache hits. */
  tokenRequests: number

  /** The number of token authorization attempts that failed before cancellation. */
  tokenFailures: number

  /** The number of subscription change requests sent. */
  subscriptionChanges: number

  /** The number of subscription changes that fell back to reconnecting. */
  subscriptionFallbacks: number

  /** The number of currently joined channels. */
  channels: number

  /** The number of currently joined presence channels. */
  presenceChannels: number

  /** The number of independent streams that have not closed. */
  streams: number

  /** The current replay cursor of the shared connection. */
  lastEventId: string | undefined

  /** The most recently announced ID of the shared SSE connection. */
  connectionId: string | undefined

  /** The Unix time in milliseconds of the last data event passed to dispatch. */
  lastEventAt: number | undefined
}

/** The arguments delivered to listeners for each client event. */
type ClientEventArgs = {
  /** Delivers a replay gap notification. */
  gap: []
  /** Reports a shared connection that opened. */
  connected: []
  /** Reports that the server finished attaching the shared connection. */
  attached: []
  /** Reports a failed or dropped shared connection. */
  disconnected: []
  /** Reports a channel denied authorization by the application. */
  unauthorized: [status: number, channelName: string]
  /** Reports a client protocol or configuration error. */
  error: [error: Error]
}

/** The names of events emitted by the client. */
type ClientEvent = keyof ClientEventArgs

/** A state reached while preparing a shared connection. */
type ConnectionPreparation = 'connecting' | 'disconnected' | 'failed'

/** A joined channel and its registered event callbacks. */
type Subscription = {
  /** The subscription exposed to the application. */
  channel: Channel
  /** The callbacks registered by wire event name. */
  listeners: ChannelListeners
  /** The join state shared by every alias of this topic. */
  topic: JoinedTopic
}

/** The attachment state of a single wire topic. */
type JoinedTopic = {
  /** Whether this topic is still waiting for its first attach marker. */
  pending: boolean
}

/** The prefix that identifies a private topic on the server. */
const privatePrefix = 'private-'

/** Reports whether a wire topic needs a signed grant. */
function requiresToken(topic: string): boolean {
  return topic.startsWith(privatePrefix) || topic.startsWith(presencePrefix)
}

/** The maximum number of simultaneous built-in authorization requests per attempt. */
const authorizationConcurrency = 4

/** The request target byte budget, reserving 2 KiB of the server limit for headers and the request line. */
const requestTargetBudget = 6 * 1024

/** An encoded connection ID occupies 32 bytes. */
const reservedConnectionId = '0'.repeat(32)

/** The longest encoded replay cursor has two 18-digit components. */
const reservedCursor = '0'.repeat(18) + '-' + '0'.repeat(18)

/** Validates a token response before using it in a comma-delimited list. */
function isAuthorizationToken(value: unknown): value is AuthorizationToken {
  return value !== null && typeof value === 'object' &&
    'token' in value && typeof value.token === 'string' && value.token !== '' && !value.token.includes(',') &&
    'expires_at' in value && typeof value.expires_at === 'number' && Number.isFinite(value.expires_at) &&
    (!('channels' in value) || value.channels === undefined ||
      (Array.isArray(value.channels) && [...value.channels].every(channel => typeof channel === 'string')))
}

/** Rejects a failure limit that is not a positive integer. */
function validateFailureLimit(value: number, option: 'streamMaxFailures' | 'maxFailures'): void {
  if (!Number.isInteger(value) || value < 1) {
    throw new RangeError(option + ' must be an integer greater than or equal to 1')
  }
}

/** Carries the HTTP status of an unsuccessful built-in authorization response. */
class AuthorizationResponseError extends Error {
  /** Records the status and retry header of the response. */
  public constructor(public readonly status: number, public readonly retryAfter: string | null) {
    super('Murmur authorization failed')
  }
}

/** Multiplexes channel subscriptions and opens independent streams. */
export class Murmur {
  /** The joined channels and their callbacks, indexed by subscription name and kind. */
  protected readonly channels = new Map<string, Subscription>()

  /** The wire topics with at least one joined channel. */
  protected readonly topics = new Map<string, JoinedTopic>()

  /** The callbacks registered for client events. */
  protected readonly listeners: {
    [Event in ClientEvent]: Set<(...args: ClientEventArgs[Event]) => void>
  } = {
    gap: new Set(),
    connected: new Set(),
    attached: new Set(),
    disconnected: new Set(),
    unauthorized: new Set(),
    error: new Set(),
  }

  /** Observers of shared connection preparation. */
  protected readonly preparationListeners = new Set<(state: ConnectionPreparation) => void>()

  /** The transport for the shared event stream. */
  protected readonly transport: Transport

  /** The active streams created by this client. */
  protected readonly streams = new Set<MurmurStream>()

  /** The cumulative counters reported by stats(). */
  protected readonly counts = {
    connections: 0,
    disconnections: 0,
    staleReconnects: 0,
    events: 0,
    gaps: 0,
    tokenRequests: 0,
    tokenFailures: 0,
    /** Subscription change requests sent on an attached connection. */
    subscriptionChanges: 0,
    /** Changes recovered by replacing the connection. */
    subscriptionFallbacks: 0,
  }

  /** The time the last valid shared data event was received. */
  protected lastEventAt?: number

  /** The ID most recently announced by the shared connection. */
  protected connectionId?: string

  /** Whether the stream that announced that ID supported tab exclusion. */
  private connectionSupportsTabExclusion = false

  /** Whether a protocol mismatch has already been reported. */
  protected protocolMismatchReported = false

  /** The client's retry settings, also used as the defaults for streams. */
  protected readonly retryOptions: RetryOptions

  /** The time that must remain on a cached token for it to be reused, in seconds. */
  protected readonly tokenRefreshMarginSeconds: number

  /** The default limit on consecutive independent stream attempts without attachment or replay progress. */
  protected readonly streamMaxFailures: number

  /** The reusable tokens associated with each authorized private topic. */
  protected readonly cachedTokens = new Map<string, AuthorizationToken[]>()

  /** The number of pre-open failures that could indicate credential rejection since attachment. */
  protected preOpenCredentialFailures = 0

  /** The next credential-bearing failure that triggers an automatic refresh. */
  protected nextCredentialRefresh = 2

  /** The private topics waiting for explicit authorization or a new join. */
  protected readonly deniedTopics = new Set<string>()

  /** Stores authorization outcomes that a replacement leader can inherit. */
  private readonly denialStatuses = new Map<string, { status: number; denial: string }>()

  /** The subscriptions sent on the attempt waiting for its attach marker. */
  protected attemptSubscriptions: Subscription[] = []

  /** Whether a channel change has queued a connection update. */
  protected connectionQueued = false

  /** Removes browser listeners installed for this client. */
  protected removeLifecycleListeners?: () => void

  /** The pending suspension after the document became hidden. */
  protected hiddenTimer?: ReturnType<typeof setTimeout>

  /** Whether the last stream preparation reached a terminal failure. */
  protected preparationFailed = false

  /** Whether the shared stream is suspended by the page lifecycle. */
  protected suspended?: 'hidden' | 'cached'

  /** Whether the client has been permanently closed. */
  protected closed = false

  /** Capabilities announced on the current connection. */
  protected readonly capabilities = new Set<string>()
  /** Presence support announced by the current stream. */
  protected presenceSupported?: boolean

  /** Channel instances already notified of an unsupported stream. */
  protected readonly unsupportedPresence = new WeakSet<PresenceChannel>()

  /** Presence joins that were left locally before the server removed their topics. */
  protected readonly presenceAwaitingRemoval = new Set<string>()

  /** Whether automatic transport negotiation is enabled. */
  protected readonly autoTransport: boolean

  /** The transport to use for the next attempt. */
  protected nextTransport: StreamKind

  /** Whether the client has permanently selected EventSource. */
  protected eventSourcePinned = false

  /** Whether an EventSource announcement promoted the next attempt to fetch. */
  protected promotedToFetch = false

  /** Whether the current subscriptions fit in an EventSource URL. */
  protected eventSourceFits = true

  /** The private credentials sent on the current attempt. */
  protected attemptTokens = new Set<string>()

  /** Whether fetch has opened successfully at least once. */
  protected fetchOpened = false

  /** The transport of the currently open stream. */
  protected openTransport?: StreamKind

  /** Sends changes for the active control credential. */
  private readonly subscriptionSync: SubscriptionSync

  /** Cancels outstanding work for the attached stream. */
  private liveSession?: AbortController

  /** Whether a subscription update is running for this stream. */
  private syncing = false

  /** Cancels authorization for the current iteration. */
  private liveAuthorization?: AbortController

  /** Consecutive network errors or deadlines since the last applied change. */
  private changeTransportFailures = 0

  /** The wire topics accepted on this stream and their attach positions. */
  private activeTopics = new Map<string, string | null>()

  /** The channels already notified of attachment on this stream. */
  private readonly attachedSubscriptions = new Set<Subscription>()

  /** Whether the desired set changed since the last sync started. */
  private syncDirty = false

  /** The latest grant expiry due for refresh when the renewal timer fires. */
  private renewalDueBy?: number

  /** Disables live requests after an origin rejection or repeated transport failures. */
  private liveDisabled = false

  /** Schedules renewal of the active grants. */
  private renewalTimer?: ReturnType<typeof setTimeout>

  /** The last announced expiry of the current private grants. */
  private renewalExpiry: number | null = null

  /** Live joins waiting for the stream cursor to reach their attach position. */
  private readonly liveConfirmations = new Map<Subscription, string | null>()

  /** Coordinates this tab with the shared SSE owner. */
  private sharing?: TabSharing

  /** The last stream state announced by the leader. */
  private sharedState?: State

  /** Tracks attachments and individual authorization outcomes already delivered. */
  private readonly sharedOutcomes = new Map<string, string | 0>()

  /** Tracks presence failures already delivered on this tab. */
  private readonly sharedPresenceFailures = new Map<string, PresenceError['reason']>()
  /** Relays protocol observations from the leader’s ordinary client. */
  private relay?: {
    frame(value: Frame): void
    state(): void
    events: Set<string>
    preparation: ConnectionPreparation
    announcement?: Announcement
    replaying: boolean
    attached: Set<string>
    epoch: number
    denials: number
  }

  /** Creates a client for the given streaming endpoint. */
  public constructor(protected readonly options: MurmurOptions) {
    const timeoutMs = options.subscriptionTimeoutMs ?? 5000
    if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
      throw new RangeError('subscriptionTimeoutMs must be finite and greater than zero')
    }
    this.subscriptionSync = new SubscriptionSync({
      fetch: (input, init) => options.streamFetch ? options.streamFetch(input, init) : globalThis.fetch(input, init),
      url: options.url,
      timeoutMs,
      credentials: options.withCredentials ? 'include' : 'same-origin',
    })
    const retryMs = options.retryMs ?? 3000
    this.retryOptions = {
      retryMs,
      maxRetryMs: options.maxRetryMs ?? Math.max(30_000, retryMs),
      retryJitter: options.retryJitter ?? 0.25,
    }
    validateRetryOptions(this.retryOptions)
    for (const name of ['heartbeatTimeoutMs', 'closeWhenHiddenMs'] as const) {
      const value = options[name]
      if (value !== undefined && value !== false && (!Number.isFinite(value) || value <= 0)) {
        throw new RangeError(name + ' must be finite and greater than zero')
      }
    }

    this.tokenRefreshMarginSeconds = options.tokenRefreshMarginSeconds ?? 30
    if (!Number.isFinite(this.tokenRefreshMarginSeconds) || this.tokenRefreshMarginSeconds < 0) {
      throw new RangeError('tokenRefreshMarginSeconds must be finite and greater than or equal to zero')
    }

    this.streamMaxFailures = options.streamMaxFailures ?? 8
    validateFailureLimit(this.streamMaxFailures, 'streamMaxFailures')

    const transport = options.transport === undefined ? 'auto' : options.transport
    if (transport !== 'auto' && transport !== 'fetch' && transport !== 'eventsource') {
      throw new RangeError('transport must be auto, fetch or eventsource')
    }
    this.autoTransport = transport === 'auto' && options.EventSource === undefined &&
      typeof (options.streamFetch ?? globalThis.fetch) === 'function' &&
      typeof ReadableStream === 'function' && typeof TextDecoder === 'function' && typeof AbortController === 'function'
    this.nextTransport = transport === 'fetch' || this.autoTransport ? 'fetch' : 'eventsource'

    this.transport = new Transport(
      this.retryOptions,
      (signal, lastEventId) => this.prepareStream(signal, lastEventId),
      (event, data, id) => {
        this.receive(event, data, id)
        if (this.relay && event !== 'murmur.connected') this.relay.frame({ event, data, id })
        if (event === 'murmur.connected' || event === 'murmur.attached' ||
          event === 'murmur.presence.failed' || event === 'murmur.presence.members') this.relay?.state()
      },
      (event, _madeProgress, kind) => {
        this.openTransport = kind
        this.capabilities.clear()
        if (event === 'connected') {
          if (kind === 'fetch') {
            this.fetchOpened = true
            this.promotedToFetch = false
          }
          this.counts.connections++
        } else {
          this.presenceSupported = undefined
          this.resetLiveSession()
          this.attemptSubscriptions = []
          this.counts.disconnections++
        }
        if (this.relay) this.relay.announcement = undefined
        this.emit(event)
        this.relay?.state()
      },
      (url, status, code, kind, openingThrew) => this.handlePreOpenError(url, status, code, kind, openingThrew),
      undefined,
      options.heartbeatTimeoutMs,
      () => { this.counts.staleReconnects++ },
      () => this.relay?.frame({ event: 'murmur.heartbeat', data: '{}' }),
    )
    this.sharing = TabSharing.create(options, {
      lead: (cursor, denials, epoch) => this.openTabLeader(cursor, denials, epoch),
      frame: ({ event, data, id }) => this.receive(event, data, id),
      state: state => this.applySharedState(state),
      demote: () => this.disconnectSharedState(),
      unsupported: () => {
        this.disconnectSharedState()
        this.sharing = undefined
        if (options.lifecycle !== false) this.listenForLifecycle()
        this.updateEvents()
        this.scheduleConnection()
      },
    })
    if (!this.sharing && options.lifecycle !== false) {
      this.listenForLifecycle()
    }
  }

  /** Joins a public channel. */
  public channel(name: string): Channel {
    return this.join('public:' + name, name)
  }

  /** Joins a private channel and authorizes its topic before connecting. */
  public private(name: string): Channel {
    return this.join('private:' + name, privatePrefix + name)
  }

  /** Joins a presence channel and authorizes its topic before connecting. */
  public presence(name: string): PresenceChannel {
    return this.join('presence:' + name, presencePrefix + name, PresenceChannel)
  }

  /** Opens an independent stream using a server-issued subscription URL. */
  public stream(url: string, options: StreamOptions = {}): MurmurStream {
    const retryMs = options.retryMs ?? this.retryOptions.retryMs
    const retryOptions = {
      retryMs,
      maxRetryMs: options.maxRetryMs ?? Math.max(this.retryOptions.maxRetryMs, retryMs),
      retryJitter: options.retryJitter ?? this.retryOptions.retryJitter,
    }
    const maxFailures = options.maxFailures ?? this.streamMaxFailures
    validateRetryOptions(retryOptions)
    validateFailureLimit(maxFailures, 'maxFailures')

    const stream = new MurmurStream(
      url,
      this.options.EventSource,
      this.options.withCredentials ?? false,
      retryOptions,
      maxFailures,
      closed => { this.streams.delete(closed) },
      this.options.heartbeatTimeoutMs,
    )
    if (this.closed) {
      stream.close()
    } else {
      this.streams.add(stream)
    }
    return stream
  }

  /** Leaves the subscriptions joined with the given name. */
  public leave(name: string): void {
    this.leaveSubscription(name, false)
    this.leaveSubscription(name, true)
    this.leaveSubscription(name, 'presence')
  }

  /**
   * Leaves exactly one subscription by its name and kind.
   *
   * @internal
   */
  public leaveSubscription(name: string, isPrivate: boolean | 'presence'): void {
    const key = (isPrivate === 'presence' ? 'presence:' : isPrivate ? 'private:' : 'public:') + name
    const subscription = this.channels.get(key)
    if (!subscription) {
      return
    }

    this.liveConfirmations.delete(subscription)
    this.attachedSubscriptions.delete(subscription)
    subscription.channel.detach()
    this.channels.delete(key)
    this.sharedOutcomes.delete(key)
    this.sharedPresenceFailures.delete(key)
    this.relay?.attached.delete(key)
    const topic = subscription.channel.name
    if (subscription.channel instanceof PresenceChannel && this.liveSession) this.presenceAwaitingRemoval.add(topic)
    if (![...this.channels.values()].some(({ channel }) => channel.name === topic)) {
      this.topics.delete(topic)
      this.deniedTopics.delete(topic)
      this.denialStatuses.delete(topic)
      const group = this.cachedTokens.get(topic)
      this.cachedTokens.delete(topic)
      if (group && group.length > 1) {
        for (const [other, tokens] of this.cachedTokens) {
          if (tokens === group) {
            this.cachedTokens.delete(other)
          }
        }
      }
    }
    this.updateEvents()
    this.scheduleConnection()
  }

  /** Retries authorization for denied channels with this name, or for all denied channels. */
  public reauthorize(name?: string): void {
    if (this.sharing) {
      this.sharing.reauthorize(name)
      return
    }
    if (name !== undefined) {
      const privateDenied = this.deniedTopics.delete(privatePrefix + name)
      const presenceDenied = this.deniedTopics.delete(presencePrefix + name)
      if (!privateDenied && !presenceDenied) {
        return
      }
    } else if (this.deniedTopics.size > 0) {
      this.deniedTopics.clear()
    } else {
      return
    }
    this.scheduleConnection()
  }

  /** Registers a client event listener and returns a function that removes it. */
  public on<Event extends ClientEvent>(event: Event, listener: (...args: ClientEventArgs[Event]) => void): () => void {
    const listeners = this.listeners[event]
    if (!this.closed) {
      listeners.add(listener)
    }
    return () => {
      listeners.delete(listener)
    }
  }

  /**
   * Registers a connector observer for deliberate connection changes and terminal preparation states.
   *
   * @internal
   */
  public onConnectionPreparation(listener: (state: ConnectionPreparation) => void): void {
    if (!this.closed) {
      this.preparationListeners.add(listener)
    }
  }

  /** Returns the server-issued ID used for Laravel sender exclusion. */
  public socketId(): string | undefined {
    if (this.connectionId && this.sharing && this.connectionSupportsTabExclusion) {
      return this.connectionId + '.' + this.sharing.id
    }
    return this.connectionId
  }

  /** Returns a fresh snapshot of shared connection activity and active subscriptions. */
  public stats(): MurmurStats {
    return {
      ...this.counts,
      connected: this.transport.connected,
      ...this.sharedState?.stats,
      sharing: this.sharing?.role ?? (this.options.shareAcrossTabs ? 'unsupported' : 'off'),
      ...(this.sharing?.role === 'leader' ? { tabs: this.sharing.tabs } : {}),
      channels: this.channels.size,
      presenceChannels: [...this.channels.values()].filter(({ channel }) => channel instanceof PresenceChannel).length,
      streams: this.streams.size,
      lastEventId: this.sharing ? this.sharing.lastEventId : this.transport.replayCursor,
      connectionId: this.connectionId,
      lastEventAt: this.sharedState?.stats.lastEventAt ?? this.lastEventAt,
    }
  }

  /** Closes channels and streams and cancels outstanding connection attempts. */
  public close(): void {
    this.closed = true
    this.connectionId = undefined
    this.connectionSupportsTabExclusion = false
    this.sharing?.close()
    if (this.sharedState) this.sharedState.stats = { ...this.sharedState.stats, connected: false }
    this.removeLifecycleListeners?.()
    this.removeLifecycleListeners = undefined
    clearTimeout(this.hiddenTimer)
    this.hiddenTimer = undefined
    this.resetLiveSession()
    this.transport.close()
    for (const stream of this.streams) {
      stream.close()
    }
    for (const { channel } of this.channels.values()) {
      channel.detach()
    }
    this.channels.clear()
    this.topics.clear()
    this.attemptSubscriptions = []
    for (const listeners of Object.values(this.listeners)) {
      listeners.clear()
    }
    this.cachedTokens.clear()
    this.deniedTopics.clear()
    this.updateEvents()
    this.reportPreparation('disconnected')
    this.preparationListeners.clear()
  }

  /** Creates a subscription or returns the existing channel for the same name and kind. */
  protected join(key: string, topic: string): Channel
  protected join(key: string, topic: string, ChannelType: typeof PresenceChannel): PresenceChannel
  protected join(key: string, topic: string, ChannelType: typeof Channel = Channel): Channel {
    const existing = this.channels.get(key)
    if (existing) {
      return existing.channel
    }

    const listeners: ChannelListeners = new Map()
    const whisperAvailable = () => this.capabilities.has('whisper') && (this.sharing !== undefined || this.subscriptionSync.available) && this.channels.get(key)?.channel === channel
    const sendWhisper = key.startsWith('public:') ? undefined : (event: string, data: unknown) =>
      whisperAvailable()
        ? this.sharing?.whisper(key, event, data) ?? this.subscriptionSync.whisper(topic, event, data)
        : Promise.resolve(false)
    const channel: Channel = new ChannelType(topic, this.options.namespace ?? 'App.Events', listeners, () => this.updateEvents(), sendWhisper, whisperAvailable)
    if (!this.closed) {
      const joinedTopic = this.topics.get(topic) ?? { pending: true }
      this.topics.set(topic, joinedTopic)
      this.channels.set(key, { channel, listeners, topic: joinedTopic })
      if (channel instanceof PresenceChannel) {
        if (this.activeTopics.has(topic) || this.presenceAwaitingRemoval.has(topic)) {
          joinedTopic.pending = true
          this.resetLiveSession()
        }
        this.updateEvents()
        queueMicrotask(() => {
          if (this.channels.get(key)?.channel === channel) this.reportUnsupportedPresence(channel)
        })
      }
      this.scheduleConnection()
    }
    return channel
  }

  /** Applies channel changes together when the current tick ends. */
  protected scheduleConnection(): void {
    if (this.sharing) {
      this.updateEvents()
      return
    }
    if (this.channels.size > 0 && this.liveSession && !this.liveDisabled) {
      this.syncDirty = true
      this.liveAuthorization?.abort()
      this.queueSubscriptionSync()
      return
    }
    this.resetLiveSession()
    this.transport.cancelPending()
    if (this.channels.size === 0) {
      this.attemptSubscriptions = []
      this.transport.close()
      this.reportPreparation('disconnected')
      return
    }
    if (this.connectionQueued) {
      return
    }

    this.connectionQueued = true
    queueMicrotask(() => {
      this.connectionQueued = false
      if (!this.closed && !this.suspended && this.channels.size > 0) {
        this.transport.connect()
        this.reportPreparation('connecting')
      }
    })
  }

  /** Installs browser signals where their event targets are available. */
  protected listenForLifecycle(): void {
    const document = globalThis.document
    const removals: (() => void)[] = []
    const listen = (target: Pick<EventTarget, 'addEventListener' | 'removeEventListener'> | undefined,
      event: string, handler: EventListener): void => {
      if (typeof target?.addEventListener === 'function' && typeof target.removeEventListener === 'function') {
        target.addEventListener(event, handler)
        removals.push(() => target.removeEventListener(event, handler))
      }
    }
    const wake = (online = false) => {
      if (!this.suspended) {
        this.transport.wake(online)
      }
    }
    listen(globalThis, 'online', () => wake(true))
    listen(globalThis, 'pagehide', event => {
      if ('persisted' in event && event.persisted === true) {
        this.suspendConnection('cached')
      }
    })
    listen(globalThis, 'pageshow', event => {
      if (this.suspended === 'cached' && 'persisted' in event && event.persisted === true) {
        this.resumeConnection()
      }
      wake()
    })
    listen(document, 'resume', () => wake())
    const visibilityChanged = () => {
      clearTimeout(this.hiddenTimer)
      this.hiddenTimer = undefined
      if (document?.visibilityState === 'visible') {
        if (this.suspended === 'hidden') {
          this.resumeConnection()
        }
        wake()
      } else if (document.visibilityState === 'hidden' && typeof this.options.closeWhenHiddenMs === 'number') {
        this.scheduleHiddenClose(document, Date.now() + this.options.closeWhenHiddenMs)
      }
    }
    listen(document, 'visibilitychange', visibilityChanged)
    if (document?.visibilityState === 'hidden') visibilityChanged()
    this.removeLifecycleListeners = () => {
      for (const remove of removals) {
        remove()
      }
    }
  }

  /** Suspends the connection after the document's hidden deadline. */
  protected scheduleHiddenClose(document: Document, deadline: number): void {
    this.hiddenTimer = setTimeout(() => {
      this.hiddenTimer = undefined
      if (document.visibilityState !== 'hidden' || this.suspended) return
      if (Date.now() < deadline) {
        this.scheduleHiddenClose(document, deadline)
      } else {
        this.suspendConnection('hidden')
      }
    }, Math.min(deadline - Date.now(), 2_147_483_647))
  }

  /** Stops the active attempt while retaining subscriptions and its replay cursor. */
  protected suspendConnection(reason: 'hidden' | 'cached'): void {
    if (this.preparationFailed || this.suspended === reason) return
    const wasConnected = this.transport.connected
    this.suspended = reason
    clearTimeout(this.hiddenTimer)
    this.hiddenTimer = undefined
    this.transport.close()
    this.resetLiveSession()
    this.capabilities.clear()
    this.presenceSupported = undefined
    this.openTransport = undefined
    this.attemptSubscriptions = []
    if (wasConnected) {
      this.emit('disconnected')
    }
    this.reportPreparation('disconnected')
  }

  /** Reopens the shared connection when the page resumes. */
  protected resumeConnection(): void {
    this.suspended = undefined
    this.scheduleConnection()
  }

  /** Invalidates control work before the stream is replaced or closed. */
  private resetLiveSession(): void {
    this.presenceAwaitingRemoval.clear()
    this.liveSession?.abort()
    this.liveSession = undefined
    this.liveAuthorization = undefined
    this.activeTopics.clear()
    this.attachedSubscriptions.clear()
    this.subscriptionSync.reset(undefined)
    this.syncing = false
    this.syncDirty = false
    this.renewalDueBy = undefined
    clearTimeout(this.renewalTimer)
    this.renewalExpiry = null
    this.liveConfirmations.clear()
  }

  /** Coalesces changes and gives an outstanding request or retry precedence. */
  private queueSubscriptionSync(): void {
    const session = this.liveSession
    if (!session || this.syncing) return
    this.syncing = true
    queueMicrotask(() => {
      if (!session.signal.aborted) void this.syncSubscriptions(session.signal)
    })
  }

  /** Sends the desired set and processes follow-up changes on the same stream. */
  private async syncSubscriptions(signal: AbortSignal): Promise<void> {
    let refreshed = false
    let staleRetried = false
    let resendGrants = false
    let changed = false
    let retry = false
    let deferred: string[] = []
    let interruptedActive: string[] = []
    let renewTopics: string[] = []
    let deferRenewal = false
    let renewalAuthorized = false
    try {
      while ((this.syncDirty || this.renewalDueBy !== undefined || retry) && !signal.aborted) {
        changed ||= this.syncDirty
        this.syncDirty = false
        const wasRetry = retry
        retry = false
        const subscriptions = [...this.channels.values()]
        const requested = [...new Set(subscriptions.map(({ channel }) => channel.name))]
        const privateTopics = requested.filter(topic => requiresToken(topic) && !this.deniedTopics.has(topic))
        if (this.renewalDueBy !== undefined) {
          renewTopics = this.grantsDueForRenewal(privateTopics, this.renewalDueBy)
          this.renewalDueBy = undefined
          renewalAuthorized = false
        }
        const newTopics = privateTopics.filter(topic => refreshed || !this.activeTopics.has(topic))
        const now = Date.now() / 1000
        const authorizing = newTopics.filter(topic => !deferred.includes(topic) && !interruptedActive.includes(topic) &&
          !(resendGrants && this.cachedTokens.get(topic)?.some(({ expires_at }) => expires_at > now)))
        const renewing = deferRenewal ? [] : renewTopics.filter(topic => privateTopics.includes(topic))
        const authorizingRenewal: string[] = renewalAuthorized ? [] : renewing.filter(topic => !authorizing.includes(topic))
        if (!await this.authorizeLiveChange(authorizing, authorizingRenewal, signal)) {
          const minimumExpiry = Date.now() / 1000 + this.tokenRefreshMarginSeconds
          deferred = [...new Set([...deferred, ...authorizing.filter(topic => !this.activeTopics.has(topic) &&
            !this.cachedTokens.get(topic)?.every(({ expires_at }) => expires_at > minimumExpiry),
          )])]
          interruptedActive = [...new Set([...interruptedActive, ...authorizing.filter(topic => this.activeTopics.has(topic))])]
          deferRenewal ||= authorizingRenewal.length > 0
          continue
        }
        signal.throwIfAborted()
        renewalAuthorized ||= authorizingRenewal.length > 0
        const topics = requested.filter(topic =>
          !this.deniedTopics.has(topic) && this.topics.has(topic) && !deferred.includes(topic),
        )
        const hasDeferred = requested.some(topic => deferred.includes(topic))
        deferred = []
        if (topics.length === 0) {
          if (hasDeferred) {
            retry = true
            continue
          }
          this.resetLiveSession()
          this.scheduleConnection()
          return
        }
        if (!wasRetry && renewing.length === 0 &&
          topics.length === this.activeTopics.size && topics.every(topic => this.activeTopics.has(topic))) {
          this.presenceAwaitingRemoval.clear()
          this.queueLiveConfirmations(subscriptions)
          this.confirmLiveJoins()
          retry = hasDeferred || deferRenewal
          deferRenewal = false
          continue
        }
        const tokens = new Set(topics
          .filter(topic => resendGrants || refreshed || !this.activeTopics.has(topic) || renewing.includes(topic))
          .flatMap(topic => (this.cachedTokens.get(topic) ?? []).filter(({ expires_at }) => expires_at > Date.now() / 1000)
            .map(({ token }) => token)))
        this.counts.subscriptionChanges++
        const result = await this.subscriptionSync.send(topics, [...tokens], signal)
        signal.throwIfAborted()
        if (result.kind === 'applied') {
          this.changeTransportFailures = 0
          const previous = this.activeTopics
          this.activeTopics = new Map(result.topics
            .filter(topic => !result.denied.includes(topic))
            .map(topic => {
              const position = previous.get(topic)
              return [topic, position === undefined ? result.position : position]
            }))
          for (const topic of this.presenceAwaitingRemoval) {
            if (!this.activeTopics.has(topic)) this.presenceAwaitingRemoval.delete(topic)
          }
          for (const [subscription] of this.liveConfirmations) {
            if (!this.activeTopics.has(subscription.channel.name)) this.liveConfirmations.delete(subscription)
          }
          const retryCoverage = !resendGrants &&
            result.denied.some(topic => previous.has(topic) && !topic.startsWith(presencePrefix))
          const denied = retryCoverage ? result.denied.filter(topic => topic.startsWith(presencePrefix)) : result.denied
          for (const topic of denied) {
            const joined = this.topics.get(topic)
            if (joined) joined.pending = true
          }
          for (const subscription of this.attachedSubscriptions) {
            if (denied.includes(subscription.channel.name)) this.attachedSubscriptions.delete(subscription)
          }
          this.deny(denied.filter(topic => this.topics.has(topic)), 403)
          signal.throwIfAborted()
          if (retryCoverage) {
            resendGrants = true
            retry = true
            continue
          }
          this.queueLiveConfirmations(subscriptions)
          if (renewing.length === 0 || this.renewalExpiry !== result.expiresAt) this.scheduleRenewal(result.expiresAt)
          this.confirmLiveJoins()
          changed = false
          refreshed = false
          interruptedActive = []
          staleRetried = false
          resendGrants = false
          if (!deferRenewal) renewTopics = []
          retry = hasDeferred || deferRenewal
          deferRenewal = false
          renewalAuthorized = false
        } else if (result.kind === 'retry') {
          retry = true
          await waitForSubscriptionRetry(result.delayMs, signal)
        } else if ((result.kind === 'stale' && !staleRetried) || (result.kind === 'invalid_token' && !refreshed)) {
          if (result.kind === 'invalid_token') {
            refreshed = true
            renewalAuthorized = false
            for (const topic of privateTopics) this.cachedTokens.delete(topic)
          } else {
            staleRetried = true
          }
          retry = true
        } else {
          if (result.kind === 'reconnect') {
            if (result.transportFailed) this.changeTransportFailures++
            this.liveDisabled ||= result.originRejected === true || this.changeTransportFailures >= 2
          }
          if (changed || this.syncDirty || result.kind === 'stale' || this.liveDisabled) this.fallbackSubscriptionSync()
          return
        }
      }
    } catch {
      if (!signal.aborted && (changed || this.syncDirty)) this.fallbackSubscriptionSync()
    } finally {
      if (!signal.aborted) this.syncing = false
    }
  }

  /** Runs authorization until the session closes or the desired set changes. */
  private async authorizeLiveChange(topics: string[], renewal: string[], signal: AbortSignal): Promise<boolean> {
    const controller = new AbortController()
    this.liveAuthorization = controller
    const abort = () => controller.abort()
    signal.addEventListener('abort', abort, { once: true })
    try {
      const cancelled = new Promise<false>(resolve => {
        controller.signal.addEventListener('abort', () => resolve(false), { once: true })
      })
      const authorize = async () => {
        await this.authorize(topics, controller.signal)
        controller.signal.throwIfAborted()
        await this.authorize(renewal, controller.signal, true)
        return true
      }
      return await Promise.race([cancelled, authorize()])
    } finally {
      signal.removeEventListener('abort', abort)
      if (this.liveAuthorization === controller) this.liveAuthorization = undefined
    }
  }

  /** Selects active grants that have reached their refresh window. */
  private grantsDueForRenewal(topics: string[], dueBy: number): string[] {
    const expiries = new Map(topics.filter(topic => this.activeTopics.has(topic)).map(topic =>
      [topic, Math.max(...(this.cachedTokens.get(topic) ?? []).map(({ expires_at }) => expires_at))],
    ))
    const earliest = Math.min(...expiries.values())
    return [...expiries]
      .filter(([, expiry]) => expiry <= Math.max(dueBy, earliest))
      .map(([topic]) => topic)
  }

  /** Queues one confirmation for each channel that has yet to attach. */
  private queueLiveConfirmations(subscriptions: Subscription[]): void {
    for (const subscription of subscriptions) {
      const topic = subscription.channel.name
      const position = this.activeTopics.get(topic)
      if (position === undefined || this.topics.get(topic) !== subscription.topic ||
        this.attachedSubscriptions.has(subscription) || this.liveConfirmations.has(subscription)) continue
      this.liveConfirmations.set(subscription, position)
    }
  }

  /** Reopens the stream, preserving unconfirmed joins for the fresh list. */
  private fallbackSubscriptionSync(): void {
    this.counts.subscriptionFallbacks++
    this.resetLiveSession()
    this.scheduleConnection()
  }

  /** Schedules renewal before the deadline, reserving half a short lease for delivery. */
  private scheduleRenewal(expiresAt: number | null): void {
    clearTimeout(this.renewalTimer)
    this.renewalExpiry = expiresAt
    if (expiresAt === null || this.liveDisabled) return
    const remaining = expiresAt * 1000 - Date.now()
    if (remaining <= 0) return
    const shortLease = remaining <= this.tokenRefreshMarginSeconds * 1000
    const delay = shortLease
      ? remaining / 2
      : remaining - this.tokenRefreshMarginSeconds * 1000
    this.renewalTimer = setTimeout(() => {
      if (delay > 2 ** 31 - 1) {
        this.scheduleRenewal(expiresAt)
        return
      }
      this.renewalDueBy = shortLease ? expiresAt : Date.now() / 1000 + this.tokenRefreshMarginSeconds
      this.queueSubscriptionSync()
    }, Math.min(delay, 2 ** 31 - 1))
  }

  /** Confirms live joins only when their attach positions are safe to resume from. */
  private confirmLiveJoins(): void {
    const cursor = this.transport.replayCursor
    for (const [subscription, position] of this.liveConfirmations) {
      if (position !== null && (cursor === undefined || isLaterEventId(position, cursor))) continue
      this.liveConfirmations.delete(subscription)
      subscription.topic.pending = false
      this.attachedSubscriptions.add(subscription)
      subscription.channel.attachmentConfirmed()
    }
  }

  /** Synchronizes the stream's named events with the active channel listeners. */
  protected updateEvents(): void {
    if (this.sharing) {
      if (!this.closed) this.sharing.update([...this.channels].map(([key, { channel, listeners }]) => ({
        key, events: [...listeners.keys(), ...channel.whisperEvents()],
      })))
      return
    }
    const events = new Set(this.relay?.events)
    for (const { channel, listeners } of this.channels.values()) {
      if (channel instanceof PresenceChannel) {
        for (const event of presenceEvents) events.add(event)
      }
      for (const event of channel.whisperEvents()) events.add(event)
      for (const event of listeners.keys()) {
        if (!presenceEvents.some(name => name === event)) events.add(event)
      }
    }
    this.transport.setEvents(events)
  }

  /** Returns switch to reopen with another transport, stop for a terminal failure, or undefined for backoff. */
  protected handlePreOpenError(
    _url: string, status: number | undefined, code: string | undefined, kind: StreamKind, openingThrew: boolean,
  ): 'switch' | 'stop' | undefined {
    if (kind === 'fetch' && (status === 400 || status === 413)) {
      this.attemptSubscriptions = []
      this.reportPreparation('failed')
      this.emit('error', new Error(`Murmur stream request failed with HTTP ${status}.`))
      return 'stop'
    }

    const originRejected = status === 403 && code === 'origin_not_allowed'
    if (originRejected && this.autoTransport) this.liveDisabled = true
    if (!originRejected) this.refreshAfterPreOpenError(status)
    if (this.autoTransport && !this.eventSourcePinned) {
      const legacyResponse = status === 404 || status === 405 || originRejected
      const networkFailure = status === undefined && (!this.fetchOpened || this.promotedToFetch)
      if (kind === 'fetch' && (legacyResponse || networkFailure || openingThrew) && typeof globalThis.EventSource === 'function') {
        this.eventSourcePinned = legacyResponse || this.promotedToFetch
        if (this.eventSourceFits || this.eventSourcePinned) {
          this.nextTransport = 'eventsource'
          return 'switch'
        }
      }
      if (kind === 'eventsource' && networkFailure) {
        this.nextTransport = 'fetch'
        return 'switch'
      }
    }
    return undefined
  }

  /** Builds a stream request for the current subscriptions. */
  protected async prepareStream(signal: AbortSignal, lastEventId: string | undefined): Promise<StreamAttempt | undefined> {
    this.relay?.attached.clear()
    this.capabilities.clear()
    this.presenceSupported = undefined
    for (const { channel } of this.channels.values()) {
      if (channel instanceof PresenceChannel) channel.discardPartialSnapshot()
    }
    const requested = [...this.topics.keys()]
    const privateTopics = requested.filter(topic => requiresToken(topic))
    await this.authorize(privateTopics.filter(topic => !this.deniedTopics.has(topic)), signal)
    signal.throwIfAborted()

    const topics = requested.filter(topic => !this.deniedTopics.has(topic))
    if (topics.length === 0) {
      this.reportPreparation('disconnected')
      return
    }

    const url = new URL(this.options.url, globalThis.location?.href)
    const tokens = new Set<string>()
    for (const topic of topics) {
      for (const { token } of this.cachedTokens.get(topic) ?? []) {
        tokens.add(token)
      }
    }
    for (const field of ['topics', 'token', 'connection', 'lastEventId', 'fresh']) {
      url.searchParams.delete(field)
    }

    const subscriptions = [...this.channels.values()].filter(({ channel }) => !this.deniedTopics.has(channel.name))
    const fresh = lastEventId === undefined ? [] : topics.filter(topic => !this.relay?.replaying && this.topics.get(topic)?.pending)
    this.attemptTokens = tokens
    const eventSourceUrl = new URL(url)
    eventSourceUrl.searchParams.set('topics', topics.join(','))
    if (tokens.size > 0) {
      eventSourceUrl.searchParams.set('token', [...tokens].join(','))
    }
    const largestAttempt = new URL(eventSourceUrl)
    largestAttempt.searchParams.set('connection', reservedConnectionId)
    largestAttempt.searchParams.set('lastEventId', reservedCursor)
    largestAttempt.searchParams.set('fresh', topics.join(','))
    this.eventSourceFits = new TextEncoder().encode(largestAttempt.pathname + largestAttempt.search).length <= requestTargetBudget

    const eventSourceAvailable = typeof (this.options.EventSource ?? globalThis.EventSource) === 'function'
    if (this.nextTransport === 'fetch' || (this.autoTransport && ((!this.eventSourceFits && !this.eventSourcePinned) || !eventSourceAvailable))) {
      this.attemptSubscriptions = subscriptions
      return {
        url: url.href,
        kind: 'fetch',
        open: () => new FetchSource(url.href, {
          fetch: this.options.streamFetch ?? globalThis.fetch.bind(globalThis),
          body: {
            topics,
            tokens: tokens.size > 0 ? [...tokens] : undefined,
            connection: this.connectionId,
            fresh: fresh.length > 0 ? fresh : undefined,
          },
          lastEventId,
          credentials: this.options.withCredentials ? 'include' : 'same-origin',
        }),
      }
    }

    if (!eventSourceAvailable) {
      this.reportPreparation('failed')
      this.emit('error', new Error('Murmur EventSource is unavailable.'))
      return
    }

    if (!this.eventSourceFits) {
      this.reportPreparation('failed')
      this.emit('error', new Error(
        `Murmur subscription URL exceeds the request budget with ${privateTopics.length} token-protected channels requested. Use a multi-topic token for large protected subscriptions or reduce the topic list.`,
      ))
      return
    }

    if (lastEventId !== undefined) eventSourceUrl.searchParams.set('lastEventId', lastEventId)
    if (this.connectionId !== undefined) eventSourceUrl.searchParams.set('connection', this.connectionId)
    if (fresh.length > 0) eventSourceUrl.searchParams.set('fresh', fresh.join(','))
    this.attemptSubscriptions = subscriptions
    return eventSourceAttempt(eventSourceUrl.href, this.options.EventSource, this.options.withCredentials ?? false)
  }

  /** Reports a shared connection preparation state to the connector. */
  protected reportPreparation(state: ConnectionPreparation): void {
    this.preparationFailed = state === 'failed'
    if (this.relay) {
      this.relay.preparation = state
      this.relay.state()
    }
    for (const listener of this.preparationListeners) {
      invokeListener(listener, state)
    }
  }

  /** Reuses valid credentials and authorizes missing private topics. */
  protected async authorize(topics: string[], signal: AbortSignal, renewing = false): Promise<void> {
    const minimumExpiry = Date.now() / 1000 + this.tokenRefreshMarginSeconds
    const missing = topics.filter(topic =>
      renewing || !this.cachedTokens.get(topic)?.every(({ expires_at }) => expires_at > minimumExpiry),
    )
    if (missing.length === 0) {
      return
    }

    const { authorizer } = this.options
    if (authorizer) {
      await this.authorizeTopics(topics, signal, () => authorizer([...topics], signal), true, renewing)
      return
    }

    const remaining = missing.values()
    await Promise.all(Array.from({ length: Math.min(authorizationConcurrency, missing.length) }, async () => {
      for (const topic of remaining) {
        signal.throwIfAborted()
        await this.authorizeTopics([topic], signal, () => this.requestToken(topic, signal), false, renewing)
      }
    }))
  }

  /** Records valid tokens or marks only the requested token-protected topics denied. */
  protected async authorizeTopics(
    topics: string[],
    signal: AbortSignal,
    request: () => Promise<unknown>,
    acceptsArray: boolean,
    renewing = false,
  ): Promise<void> {
    this.counts.tokenRequests++
    const startedAt = Date.now() / 1000
    let tokens: AuthorizationToken[]
    try {
      const body = await request()
      signal.throwIfAborted()
      const result: unknown[] = acceptsArray && Array.isArray(body) ? [...body] : [body]
      if (!result.every(isAuthorizationToken)) {
        throw new Error('Invalid Murmur authorization response')
      }
      tokens = result
    } catch (error) {
      signal.throwIfAborted()
      this.counts.tokenFailures++
      if ((!acceptsArray && !(error instanceof AuthorizationResponseError)) ||
        error === null || typeof error !== 'object' || !('status' in error) ||
        typeof error.status !== 'number') {
        throw error
      }

      if (!(error.status >= 400 && error.status < 500) || [408, 425, 429].includes(error.status)) {
        const header = error instanceof AuthorizationResponseError ? error.retryAfter
          : error instanceof Response ? error.headers.get('Retry-After')
            : null
        const delay = retryAfterDelay(header)
        throw delay > 0 ? new RetryAfterError(delay, error) : error
      }

      const minimumExpiry = Math.max(startedAt, Date.now() / 1000)
      const denied = acceptsArray || renewing ? topics.filter(topic =>
        !this.cachedTokens.get(topic)?.every(({ expires_at }) => expires_at > minimumExpiry),
      ) : topics
      this.deny(denied, error.status)
      return
    }

    const explicitCoverage = acceptsArray && tokens.some(({ channels }) => channels !== undefined)
    const uncovered: string[] = []
    for (const topic of topics) {
      const covering = explicitCoverage
        ? tokens.filter(({ channels }) => channels === undefined || channels.includes(topic))
        : tokens
      if (covering.length > 0) {
        this.cachedTokens.set(topic, covering)
      } else if (!renewing || !this.cachedTokens.get(topic)?.some(({ expires_at }) => expires_at > Date.now() / 1000)) {
        uncovered.push(topic)
      }
    }
    this.deny(uncovered, 403)
  }

  /** Removes uncovered topics from the connection and notifies their listeners. */
  protected deny(topics: string[], status: number): void {
    const denied = new Set(topics)
    for (const topic of denied) {
      if (this.relay) this.denialStatuses.set(topic, { status, denial: this.relay.epoch + '-' + ++this.relay.denials })
      this.deniedTopics.add(topic)
      this.cachedTokens.delete(topic)
    }
    const subscriptions = [...this.channels.values()].filter(({ channel }) => denied.has(channel.name))
    for (const { channel } of subscriptions) {
      channel.authorizationDenied(status)
    }
    this.relay?.state()
    for (const topic of denied) {
      this.emit('unauthorized', status, topic.slice(topic.startsWith(presencePrefix) ? presencePrefix.length : privatePrefix.length))
    }
  }

  /** Refreshes credentials on exponentially spaced pre-open failures that could indicate rejection. */
  protected refreshAfterPreOpenError(status: number | undefined): void {
    if (status !== undefined && status !== 401 && status !== 403) {
      return
    }
    if (this.attemptTokens.size === 0) {
      return
    }

    this.preOpenCredentialFailures++
    const firstKnownRejection = this.preOpenCredentialFailures === 1 && status !== undefined
    if (!firstKnownRejection && this.preOpenCredentialFailures !== this.nextCredentialRefresh) {
      return
    }
    this.nextCredentialRefresh *= 2
    for (const [topic, tokens] of this.cachedTokens) {
      if (tokens.some(({ token }) => this.attemptTokens.has(token))) {
        this.cachedTokens.delete(topic)
      }
    }
  }

  /** Requests an authorization response from the built-in endpoint. */
  protected async requestToken(topic: string, signal: AbortSignal): Promise<unknown> {
    const { auth, authEndpoint } = this.options
    const supplied = typeof auth?.headers === 'function' ? await auth.headers() : auth?.headers
    signal.throwIfAborted()
    const headers = supplied === undefined ? undefined : new Headers(supplied)
    const defaults: Record<string, string> = {
      Accept: 'application/json',
      'Content-Type': 'application/json',
    }
    if (auth?.credentials !== 'omit' && !headers?.has('X-XSRF-TOKEN') && typeof document !== 'undefined') {
      const xsrf = document.cookie.split(';')
        .map(cookie => cookie.trim())
        .find(cookie => cookie.startsWith('XSRF-TOKEN='))
      if (xsrf !== undefined) {
        defaults['X-XSRF-TOKEN'] = decodeURIComponent(xsrf.slice('XSRF-TOKEN='.length))
      }
    }
    if (headers) {
      for (const [name, value] of Object.entries(defaults)) {
        if (!headers.has(name)) {
          headers.set(name, value)
        }
      }
    }

    const fetch = this.options.fetch ?? globalThis.fetch.bind(globalThis)
    const response = await fetch(authEndpoint ?? '/broadcasting/auth', {
      method: 'POST',
      credentials: auth?.credentials ?? 'include',
      headers: headers ?? defaults,
      body: JSON.stringify({ channel_name: topic, socket_id: this.connectionId }),
      signal,
    })
    if (!response.ok) {
      throw new AuthorizationResponseError(response.status, response.headers.get('Retry-After'))
    }

    return response.json()
  }

  /** Dispatches a stream event to its channel or emits a gap notification. */
  protected receive(event: string, data: string, id?: string): void {
    this.confirmLiveJoins()
    if (event === 'murmur.heartbeat') return
    if (event === 'murmur.connected') {
      this.receiveConnection(data)
      return
    }
    if (event === 'murmur.attached') {
      this.receiveAttachment()
      return
    }
    if (event === 'murmur.gap') {
      this.counts.gaps++
      this.emit('gap')
      return
    }

    if (presenceEvents.some(name => name === event)) {
      if (this.presenceSupported !== true) return
      let frame: Record<string, unknown> | null
      try {
        frame = JSON.parse(data)
      } catch {
        return
      }
      if (typeof frame?.topic !== 'string' || this.deniedTopics.has(frame.topic)) return
      const key = 'presence:' + frame.topic.slice(presencePrefix.length)
      const channel = this.channels.get(key)?.channel
      if (channel instanceof PresenceChannel && channel.name === frame.topic) {
        if (event === 'murmur.presence.failed' && (frame.reason === 'full' || frame.reason === 'unavailable')) {
          this.sharedPresenceFailures.set(key, frame.reason)
        } else if (event === 'murmur.presence.members' && frame.more !== true) {
          this.sharedPresenceFailures.delete(key)
        }
        channel.receivePresence(event, frame, id)
      }
      return
    }

    const envelope = parseEnvelope(data)
    if (envelope === undefined) {
      return
    }

    this.lastEventAt = Date.now()
    if (this.sharing && envelope.exceptTab === this.sharing.id) return
    const { topic, data: payload } = envelope
    const subscriptions = [this.channels.get('public:' + topic)]
    if (topic.startsWith(privatePrefix)) {
      subscriptions.push(this.channels.get('private:' + topic.slice(privatePrefix.length)))
    }
    if (topic.startsWith(presencePrefix) && !this.deniedTopics.has(topic)) {
      subscriptions.push(this.channels.get('presence:' + topic.slice(presencePrefix.length)))
    }
    if (envelope.whisper) {
      if (event.startsWith('client-')) {
        const metadata = envelope.member === undefined ? {} : { member: envelope.member }
        for (const subscription of subscriptions.slice(1)) {
          subscription?.channel.receiveWhisper(event, payload, metadata)
        }
      }
      return
    }
    this.counts.events++
    for (const subscription of subscriptions) {
      for (const callback of subscription?.listeners.get(event) ?? []) {
        invokeListener(callback, payload)
      }
    }
  }

  /** Acknowledges only the joins included on the connection that attached. */
  protected receiveAttachment(): void {
    if (this.relay) this.relay.replaying = false
    this.preOpenCredentialFailures = 0
    this.nextCredentialRefresh = 2
    const attached = this.attemptSubscriptions
    this.attemptSubscriptions = []
    for (const { topic } of attached) {
      topic.pending = false
    }
    if (this.subscriptionSync.available && !this.liveDisabled) {
      this.liveSession ??= new AbortController()
      this.activeTopics = new Map(attached.map(({ channel }) => [channel.name, null]))
      for (const subscription of attached) this.attachedSubscriptions.add(subscription)
      const expiries = attached
        .map(({ channel }) => this.cachedTokens.get(channel.name))
        .filter(tokens => tokens !== undefined)
        .map(tokens => Math.max(...tokens.map(({ expires_at }) => expires_at)))
      if (expiries.length > 0) this.scheduleRenewal(Math.min(...expiries))
    }
    for (const { channel } of attached) {
      channel.attachmentConfirmed()
    }
    this.emit('attached')
  }

  /** Stores a valid server-issued connection ID and reports an unexpected protocol. */
  protected receiveConnection(data: string): void {
    let announcement: unknown
    try {
      announcement = JSON.parse(data)
    } catch {
      return
    }
    if (announcement === null || typeof announcement !== 'object') {
      return
    }

    if (!('connection_id' in announcement) || typeof announcement.connection_id !== 'string' ||
      announcement.connection_id.length !== 32 || /[^a-f0-9]/.test(announcement.connection_id) ||
      !('protocol' in announcement) ||
      (typeof announcement.protocol !== 'string' && !Number.isFinite(announcement.protocol))) {
      return
    }

    if ('capabilities' in announcement && Array.isArray(announcement.capabilities)) {
      for (const capability of announcement.capabilities) {
        if (typeof capability === 'string') this.capabilities.add(capability)
      }
    }
    this.presenceSupported = this.capabilities.has('presence')
    if (this.autoTransport && !this.eventSourcePinned && this.openTransport === 'eventsource') {
      this.promotedToFetch = this.capabilities.has('post')
      this.nextTransport = this.promotedToFetch ? 'fetch' : 'eventsource'
      this.eventSourcePinned = !('capabilities' in announcement)
    }
    if (!this.liveSession && typeof (this.options.streamFetch ?? globalThis.fetch) === 'function') {
      this.subscriptionSync.reset('control' in announcement && typeof announcement.control === 'string' ? announcement.control : undefined)
    }
    this.connectionId = announcement.connection_id
    this.connectionSupportsTabExclusion = 'capabilities' in announcement &&
      Array.isArray(announcement.capabilities) && announcement.capabilities.includes('tab-exclusion')
    if (this.relay) {
      this.relay.announcement = {
        connection_id: this.connectionId,
        protocol: announcement.protocol as string | number,
        capabilities: [...this.capabilities].filter(capability =>
          capability !== 'tab-exclusion' || this.connectionSupportsTabExclusion),
        heartbeat: 'heartbeat' in announcement && typeof announcement.heartbeat === 'number' &&
          Number.isFinite(announcement.heartbeat) && announcement.heartbeat > 0 ? announcement.heartbeat : undefined,
      }
    }
    for (const { channel } of this.channels.values()) {
      if (channel instanceof PresenceChannel) this.reportUnsupportedPresence(channel)
    }
    if (announcement.protocol !== 1 && !this.protocolMismatchReported) {
      this.protocolMismatchReported = true
      this.emit('error', new Error(`Murmur server announced protocol ${JSON.stringify(announcement.protocol)}; expected 1.`))
    }
  }

  /** Runs the existing protocol client against the union of tab subscriptions. */
  private openTabLeader(cursor: string | undefined, denials: Outcome[], epoch: number): Leader {
    const client = new Murmur({ ...this.options, shareAcrossTabs: false, lifecycle: false })
    client.transport.seedReplayCursor(cursor)
    const relay: NonNullable<Murmur['relay']> = client.relay = {
      frame: value => this.sharing?.publishFrame(value),
      state: () => this.sharing?.publishState(),
      events: new Set(),
      preparation: 'disconnected',
      replaying: cursor !== undefined,
      attached: new Set(),
      epoch,
      denials: 0,
    }
    for (const { key, status, denial } of denials) {
      if (denial === undefined) continue
      const name = key.slice(key.indexOf(':') + 1)
      const topic = key.startsWith('private:') ? privatePrefix + name :
        key.startsWith('presence:') ? presencePrefix + name : name
      client.deniedTopics.add(topic)
      client.denialStatuses.set(topic, { status, denial })
    }
    let hidden = false
    const lifetime = new AbortController()
    let timer: ReturnType<typeof setTimeout> | undefined
    return {
      update: topics => client.updateTabTopics(topics),
      state: includeRoster => ({
        stats: client.stats(),
        connectionSupportsTabExclusion: client.connectionSupportsTabExclusion,
        preparation: relay.preparation,
        announcement: relay.announcement,
        outcomes: client.tabOutcomes(includeRoster),
        hidden: client.suspended === 'hidden',
      }),
      hide: allHidden => {
        if (allHidden === hidden) return
        hidden = allHidden
        clearTimeout(timer)
        if (!hidden && client.suspended === 'hidden') client.resumeConnection()
        const delay = this.options.closeWhenHiddenMs
        if (hidden && typeof delay === 'number') timer = setTimeout(() => client.suspendConnection('hidden'), delay)
      },
      wake: online => {
        if (!client.suspended) client.transport.wake(online)
      },
      reauthorize: name => client.reauthorize(name),
      whisper: (key, event, data) => {
        const channel = client.channels.get(key)?.channel
        return channel && client.capabilities.has('whisper')
          ? client.subscriptionSync.whisper(channel.name, event, data, lifetime.signal) : Promise.resolve(false)
      },
      close: () => {
        client.relay = undefined
        client.close()
        lifetime.abort()
        clearTimeout(timer)
      },
    }
  }

  private updateTabTopics(topics: Topic[]): void {
    if (!this.relay) return
    const wanted = new Set(topics.map(topic => topic.key))
    for (const key of this.channels.keys()) {
      if (!wanted.has(key)) {
        const [kind] = key.split(':', 1)
        this.leaveSubscription(key.slice(key.indexOf(':') + 1), kind === 'presence' ? 'presence' : kind === 'private')
      }
    }
    for (const { key } of topics) {
      if (this.channels.has(key)) continue
      const name = key.slice(key.indexOf(':') + 1)
      const channel = key.startsWith('private:') ? this.private(name) :
        key.startsWith('presence:') ? this.presence(name) : this.channel(name)
      channel.onAttached(() => {
        this.relay?.attached.add(key)
        queueMicrotask(() => this.relay?.state())
      })
    }
    this.relay.events = new Set(topics.flatMap(topic => topic.events))
    this.updateEvents()
  }

  private tabOutcomes(includeRoster: boolean): Outcome[] {
    return [...this.channels].flatMap<Outcome>(([key, subscription]) => {
      const { channel } = subscription
      const denial = this.denialStatuses.get(channel.name)
      if (denial && this.deniedTopics.has(channel.name)) return [{ key, ...denial }]
      if (!this.transport.connected || !this.relay?.attached.has(key)) return []
      const members = includeRoster && channel instanceof PresenceChannel && channel.hasRoster ? channel.members() : undefined
      const history = members !== undefined && channel instanceof PresenceChannel ? channel.rosterHistory() : undefined
      return [{ key, status: 0, members, ...history, presenceFailure: this.sharedPresenceFailures.get(key) }]
    })
  }

  private disconnectSharedState(): void {
    const connected = this.sharedState?.stats.connected
    if (this.sharedState) {
      this.sharedState = { ...this.sharedState, stats: { ...this.sharedState.stats, connected: false }, outcomes: [], announcement: undefined }
    }
    this.capabilities.clear()
    this.presenceSupported = undefined
    for (const [key, result] of this.sharedOutcomes) {
      if (result === 0) this.sharedOutcomes.delete(key)
    }
    for (const { channel } of this.channels.values()) {
      if (channel instanceof PresenceChannel) channel.discardPartialSnapshot()
    }
    if (connected && !this.closed) this.emit('disconnected')
    if (!this.closed && this.channels.size) this.reportPreparation('connecting')
  }

  private applySharedState(state: State): void {
    const previous = this.sharedState
    this.sharedState = state
    const connectionId = state.announcement?.connection_id ?? state.stats.connectionId
    if (connectionId !== this.connectionId) {
      this.connectionId = connectionId
      this.connectionSupportsTabExclusion = false
    }
    if (connectionId !== undefined && state.connectionSupportsTabExclusion !== undefined) {
      this.connectionSupportsTabExclusion = state.connectionSupportsTabExclusion
    }
    if (previous?.stats.connected !== state.stats.connected) {
      this.capabilities.clear()
      this.presenceSupported = undefined
      for (const [key, status] of this.sharedOutcomes) {
        if (status === 0) this.sharedOutcomes.delete(key)
      }
      if (state.stats.connected) this.emit('connected')
      else if (previous?.stats.connected || state.stats.disconnections > (previous?.stats.disconnections ?? 0)) this.emit('disconnected')
    } else if (!state.stats.connected && state.stats.disconnections > (previous?.stats.disconnections ?? 0)) {
      this.emit('disconnected')
    }
    if (state.announcement && JSON.stringify(state.announcement) !== JSON.stringify(previous?.announcement)) {
      const { connection_id, protocol, capabilities } = state.announcement
      this.receiveConnection(JSON.stringify({ connection_id, protocol, capabilities }))
    }
    if (!state.stats.connected && previous?.preparation !== state.preparation) {
      this.reportPreparation(state.preparation)
      if (state.preparation === 'failed') this.emit('error', new Error('Murmur could not open the shared stream.'))
    }
    for (const { key, status, denial, members, position, tail, presenceFailure } of state.outcomes) {
      const subscription = this.channels.get(key)
      if (!subscription) continue
      const { channel } = subscription
      if (status === 0 && channel instanceof PresenceChannel && (!channel.hasRoster || state.refreshRoster) && members !== undefined) {
        channel.receiveRoster(members, position ?? null, tail ?? [])
      }
      if (channel instanceof PresenceChannel && presenceFailure !== undefined && this.sharedPresenceFailures.get(key) !== presenceFailure) {
        this.sharedPresenceFailures.set(key, presenceFailure)
        channel.reportPresenceError(presenceFailure)
      }
      const result = denial ?? 0
      if (this.sharedOutcomes.get(key) === result) continue
      this.sharedOutcomes.set(key, result)
      if (status !== 0) {
        this.deniedTopics.add(channel.name)
        channel.authorizationDenied(status)
        this.emit('unauthorized', status, channel.name.slice(channel.name.startsWith(presencePrefix) ? presencePrefix.length : privatePrefix.length))
        continue
      }
      this.deniedTopics.delete(channel.name)
      channel.attachmentConfirmed()
    }
    if (state.stats.connected && state.outcomes.some(outcome => outcome.status === 0) &&
      !previous?.outcomes.some(outcome => outcome.status === 0)) this.emit('attached')
  }

  /** Reports missing presence support once for each channel instance. */
  protected reportUnsupportedPresence(channel: PresenceChannel): void {
    if (this.presenceSupported !== false || this.deniedTopics.has(channel.name)) return
    if (this.unsupportedPresence.has(channel)) return
    this.unsupportedPresence.add(channel)
    channel.reportPresenceError('unsupported')
  }

  /** Notifies listeners of a client event. */
  protected emit<Event extends ClientEvent>(event: Event, ...args: ClientEventArgs[Event]): void {
    for (const listener of this.listeners[event]) {
      invokeListener(listener, ...args)
    }
  }
}
