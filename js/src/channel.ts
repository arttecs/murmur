import { invokeListener } from './invoke-listener.js'

/** The callbacks registered under each wire event name. */
export type ChannelListeners = Map<string, Set<(data: unknown) => void>>

/** Sender metadata provided by the server. */
export type WhisperMetadata = { member?: string }

type WhisperListener = (data: unknown, metadata: WhisperMetadata) => void
type WhisperSend = (event: string, data: unknown) => Promise<boolean>
type PendingWhisper = { data: unknown, resolve: (accepted: boolean) => void }

/** A subscription to one Murmur topic. */
export class Channel {
  /** Callbacks registered for this channel's authorization failures. */
  protected readonly errors = new Set<(status: number) => void>()

  /** Callbacks registered for the server's attachment acknowledgment. */
  protected readonly attachments = new Set<() => void>()

  private readonly whisperListeners = new Map<string, Set<WhisperListener>>()

  private readonly whisperRequests = new Map<string, { pending?: PendingWhisper }>()

  private detached = false

  /** The subscribed topic, including its prefix for private channels. */
  public readonly name: string

  /**
   * Creates a channel that reports changes to its event names.
   *
   * @internal
   */
  public constructor(
    name: string,
    protected readonly namespace: string,
    protected readonly listeners: ChannelListeners,
    protected readonly listenersChanged: () => void,
    private readonly sendWhisper?: WhisperSend,
    private readonly whisperAvailable?: () => boolean,
  ) {
    this.name = name
  }

  /** Registers a callback for an event on this channel. */
  public listen(event: string, callback: (data: unknown) => void): this {
    const name = this.eventName(event)
    const callbacks = this.listeners.get(name)
    if (callbacks) {
      callbacks.add(callback)
    } else {
      this.listeners.set(name, new Set([callback]))
      this.listenersChanged()
    }
    return this
  }

  /** Removes the callbacks for an event on this channel. */
  public stopListening(event: string): this {
    if (this.listeners.delete(this.eventName(event))) {
      this.listenersChanged()
    }
    return this
  }

  /** Sends a client event, retaining only the latest pending payload for its name. */
  public whisper(event: string, data: unknown): Promise<boolean> {
    if (!this.sendWhisper) throw new TypeError('Whispers require a private or presence channel.')
    if (this.detached || !this.whisperAvailable?.()) return Promise.resolve(false)
    const name = this.whisperName(event)
    const active = this.whisperRequests.get(name)
    if (active) {
      active.pending?.resolve(false)
      return new Promise(resolve => { active.pending = { data, resolve } })
    }

    const request: { pending?: PendingWhisper } = {}
    this.whisperRequests.set(name, request)
    const send = async (payload: unknown): Promise<boolean> => {
      try {
        return await this.sendWhisper!(name, payload)
      } catch {
        return false
      }
    }
    const first = send(data)
    void first.then(async () => {
      while (!this.detached && request.pending) {
        const pending = request.pending
        request.pending = undefined
        pending.resolve(await send(pending.data))
      }
      this.whisperRequests.delete(name)
    })
    return first
  }

  /** Registers a callback for authenticated whisper frames. */
  public listenForWhisper(event: string, callback: WhisperListener): this {
    if (!this.sendWhisper) throw new TypeError('Whispers require a private or presence channel.')
    if (this.detached) return this
    const name = this.whisperName(event)
    const callbacks = this.whisperListeners.get(name)
    if (callbacks) {
      callbacks.add(callback)
    } else {
      this.whisperListeners.set(name, new Set([callback]))
      this.listenersChanged()
    }
    return this
  }

  /** Removes all listeners for a whisper or a single registered callback. */
  public stopListeningForWhisper(event: string, callback?: WhisperListener): this {
    const name = this.whisperName(event)
    const callbacks = this.whisperListeners.get(name)
    if (callbacks && callback) callbacks.delete(callback)
    if ((!callback || callbacks?.size === 0) && this.whisperListeners.delete(name)) {
      this.listenersChanged()
    }
    return this
  }

  /** @internal */
  public whisperEvents(): Iterable<string> {
    return this.whisperListeners.keys()
  }

  /** @internal */
  public receiveWhisper(event: string, payload: unknown, metadata: WhisperMetadata): void {
    for (const callback of this.whisperListeners.get(event) ?? []) {
      invokeListener(callback, payload, metadata)
    }
  }

  private whisperName(event: string): string {
    return event.startsWith('client-') ? event : 'client-' + event
  }

  /** Registers a callback for a denied authorization request on this channel. */
  public error(callback: (status: number) => void): this {
    this.errors.add(callback)
    return this
  }

  /**
   * Delivers a denied authorization status to this channel's listeners.
   *
   * @internal
   */
  public authorizationDenied(status: number): void {
    for (const callback of this.errors) {
      invokeListener(callback, status)
    }
  }

  /**
   * Registers a callback for attachment on a connection that included this channel.
   *
   * @internal
   */
  public onAttached(callback: () => void): void {
    this.attachments.add(callback)
  }

  /**
   * Notifies listeners that the server finished attaching this subscription.
   *
   * @internal
   */
  public attachmentConfirmed(): void {
    for (const callback of this.attachments) {
      invokeListener(callback)
    }
  }

  /**
   * Clears callbacks when the owning client leaves this subscription.
   *
   * @internal
   */
  public detach(): void {
    this.detached = true
    for (const request of this.whisperRequests.values()) {
      request.pending?.resolve(false)
      request.pending = undefined
    }
    this.whisperListeners.clear()
    this.listeners.clear()
    this.errors.clear()
    this.attachments.clear()
  }

  /** Resolves an event to the name used in the stream. */
  protected eventName(event: string): string {
    if (event.startsWith('.')) {
      return event.slice(1)
    }
    return this.namespace ? this.namespace.replaceAll('.', '\\') + '\\' + event : event
  }
}
