import { parseEnvelope } from './envelope.js'
import { isLaterEventId } from './transport.js'
import type { MurmurOptions, MurmurStats } from './client.js'
import type { PresenceError, PresenceMember } from './presence.js'

export type Preparation = 'connecting' | 'disconnected' | 'failed'
export type Topic = { key: string; events: string[] }
export type Outcome = { key: string; status: number; members?: PresenceMember[]; presenceFailure?: PresenceError['reason'] }
export type Frame = { event: string; data: string; id?: string }
export type Announcement = { connection_id: string; protocol: string | number; capabilities: string[]; heartbeat?: number }
export type State = {
  stats: MurmurStats
  preparation: Preparation
  announcement?: Announcement
  outcomes: Outcome[]
  hidden: boolean
}
export type Leader = {
  update(topics: Topic[]): void
  state(includeRoster: boolean): State
  hide(hidden: boolean): void
  wake(online: boolean): void
  replayFrom(cursor: string): void
  reauthorize(name?: string): void
  whisper(key: string, event: string, data: unknown): Promise<boolean>
  close(): void
}
type Peer = { topics: Topic[]; cursor?: string; hidden: boolean }
type Host = {
  lead(cursor?: string): Leader
  frame(frame: Frame): void
  state(state: State): void
  demote(): void
  unsupported(): void
}

type RecordData = Record<string, unknown>

function record(value: unknown): value is RecordData {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

function cursor(value: unknown): value is string {
  return typeof value === 'string' && /^\d{1,18}-\d{1,18}$/.test(value)
}

function tabId(value: unknown): value is string {
  return typeof value === 'string' && /^[a-f0-9]{16}$/.test(value)
}

function key(value: unknown): value is string {
  return typeof value === 'string' && /^(public|private|presence):/.test(value)
}

function strings(value: unknown): value is string[] {
  return Array.isArray(value) && value.every(item => typeof item === 'string')
}

function peer(value: unknown): value is Peer {
  return record(value) && (value.cursor === undefined || cursor(value.cursor)) &&
    typeof value.hidden === 'boolean' && Array.isArray(value.topics) &&
    value.topics.every(topic => record(topic) && key(topic.key) && strings(topic.events))
}

function frame(value: unknown): value is Frame {
  return record(value) && typeof value.event === 'string' && value.event !== 'murmur.connected' &&
    typeof value.data === 'string' && (value.id === undefined || cursor(value.id))
}

const counters = [
  'connections', 'disconnections', 'staleReconnects', 'events', 'gaps', 'tokenRequests', 'tokenFailures',
  'subscriptionChanges', 'subscriptionFallbacks', 'channels', 'presenceChannels', 'streams',
]

function state(value: unknown): value is State {
  if (!record(value) || !record(value.stats) || typeof value.hidden !== 'boolean') return false
  const { stats, preparation, announcement, outcomes } = value
  return typeof stats.connected === 'boolean' &&
    counters.every(name => Number.isSafeInteger(stats[name]) && Number(stats[name]) >= 0) &&
    (stats.lastEventId === undefined || cursor(stats.lastEventId)) &&
    (stats.lastEventAt === undefined || Number.isFinite(stats.lastEventAt)) &&
    (stats.connectionId === undefined || (typeof stats.connectionId === 'string' && /^[a-f0-9]{32}$/.test(stats.connectionId))) &&
    (preparation === 'connecting' || preparation === 'disconnected' || preparation === 'failed') &&
    (announcement === undefined || (record(announcement) &&
      typeof announcement.connection_id === 'string' && /^[a-f0-9]{32}$/.test(announcement.connection_id) &&
      (typeof announcement.protocol === 'string' || Number.isFinite(announcement.protocol)) &&
      strings(announcement.capabilities) &&
      (announcement.heartbeat === undefined || (Number.isFinite(announcement.heartbeat) && Number(announcement.heartbeat) > 0)))) &&
    Array.isArray(outcomes) && outcomes.every(outcome => record(outcome) && key(outcome.key) &&
      Number.isInteger(outcome.status) &&
      (outcome.presenceFailure === undefined || outcome.presenceFailure === 'full' || outcome.presenceFailure === 'unavailable') &&
      (outcome.members === undefined ||
        (Array.isArray(outcome.members) && outcome.members.every(member => record(member) && typeof member.id === 'string'))))
}

function scope(options: MurmurOptions): string {
  if (typeof options.shareAcrossTabs === 'object' && options.shareAcrossTabs.key !== undefined) return options.shareAcrossTabs.key
  const base = globalThis.document.baseURI
  const resolve = (url: string | undefined) => url === undefined ? null : new URL(url, base).href
  const material = JSON.stringify([resolve(options.url), resolve(options.authEndpoint), options.namespace ?? 'App.Events'])
  let hash = 0xcbf29ce484222325n
  for (const character of material) hash = BigInt.asUintN(64, (hash ^ BigInt(character.codePointAt(0)!)) * 0x100000001b3n)
  return hash.toString(16)
}

/** Coordinates browser tabs while leaving SSE and authorization to an ordinary client. */
export class TabSharing {
  public static create(options: MurmurOptions, host: Host): TabSharing | undefined {
    if (!options.shareAcrossTabs) return
    try {
      if (typeof document === 'undefined' || !document || typeof BroadcastChannel !== 'function' ||
        typeof navigator === 'undefined' || typeof navigator.locks?.request !== 'function') return
      return new TabSharing(options, host, navigator.locks, document, 'murmur:v1:' + scope(options))
    } catch {
      return
    }
  }

  public readonly id = Array.from(crypto.getRandomValues(new Uint8Array(8)), byte => byte.toString(16).padStart(2, '0')).join('')
  private readonly bus: BroadcastChannel
  private readonly peers = new Map<string, Peer>()
  private readonly pending = new Map<number, (result: boolean) => void>()
  private requestId = 0
  private leader?: Leader
  private leaderId?: string
  private release?: () => void
  private wait?: AbortController
  private collect?: ReturnType<typeof setTimeout>
  private watchdog?: ReturnType<typeof setTimeout>
  private interval?: ReturnType<typeof setInterval>
  private cached = false
  private closed = false
  private seenLeader = false
  private hiddenStream = false
  private heartbeatMs?: number
  private topics: Topic[] = []
  private replay?: string
  private announcedCursor?: string
  private restoring = false
  private recoveryRequested = false

  private constructor(
    private readonly options: MurmurOptions,
    private readonly host: Host,
    private readonly locks: LockManager,
    private readonly page: Document,
    private readonly name: string,
  ) {
    this.bus = new BroadcastChannel(name)
    this.bus.onmessage = ({ data }) => this.receive(data)
    if (options.lifecycle !== false) {
      page.addEventListener('visibilitychange', this.visibility)
      page.addEventListener('resume', this.resume)
      globalThis.addEventListener?.('online', this.online)
      globalThis.addEventListener?.('pagehide', this.pageHide)
      globalThis.addEventListener?.('pageshow', this.pageShow)
    }
    queueMicrotask(() => {
      this.acquire()
      this.announce()
    })
  }

  public get role(): 'leader' | 'follower' {
    return this.release ? 'leader' : 'follower'
  }

  public get tabs(): number {
    return this.peers.size + 1
  }

  public get lastEventId(): string | undefined {
    return this.replay
  }

  public update(topics: Topic[]): void {
    const joined = topics.some(topic => !this.topics.some(previous => previous.key === topic.key))
    this.topics = topics
    this.announce()
    this.updateLeader()
    if (joined && this.leader) this.applyState(this.leader.state(true))
  }

  public publishState(to?: string): void {
    const leader = this.leader
    if (!leader) return
    const snapshot = leader.state(to !== undefined)
    this.send('state', { value: snapshot, to })
    if (!to) this.applyState(snapshot)
  }

  public publishFrame(value: Frame): void {
    if (!this.leader) return
    this.send('frame', { value })
    this.applyFrame(value)
  }

  public reauthorize(name?: string): void {
    if (this.leader) this.leader.reauthorize(name)
    else this.send('reauthorize', { name })
  }

  public whisper(key: string, event: string, data: unknown): Promise<boolean> {
    if (this.leader) return this.postWhisper(this.id, key, event, data)
    if (!this.leaderId) return Promise.resolve(false)
    const request = ++this.requestId
    return new Promise(resolve => {
      const timer = setTimeout(() => this.pending.get(request)?.(false), this.options.subscriptionTimeoutMs ?? 5000)
      this.pending.set(request, result => {
        clearTimeout(timer)
        this.pending.delete(request)
        resolve(result)
      })
      if (!this.send('whisper', { key, event, data, request })) this.pending.get(request)?.(false)
    })
  }

  public close(): void {
    if (this.closed) return
    this.stop()
    this.closed = true
    this.bus.close()
    this.page.removeEventListener('visibilitychange', this.visibility)
    this.page.removeEventListener('resume', this.resume)
    globalThis.removeEventListener?.('online', this.online)
    globalThis.removeEventListener?.('pagehide', this.pageHide)
    globalThis.removeEventListener?.('pageshow', this.pageShow)
  }

  private readonly resume = () => this.leader?.wake(false)

  private readonly online = () => this.leader?.wake(true)

  private readonly visibility = () => {
    this.announce()
    this.updateLeader()
    this.resume()
    this.arm()
  }

  private readonly pageHide = (event: PageTransitionEvent) => {
    if (!event.persisted) {
      this.close()
      return
    }
    this.cached = true
    this.stop()
    this.leaderId = undefined
    this.host.demote()
  }

  private readonly pageShow = (event: PageTransitionEvent) => {
    if (!event.persisted || !this.cached) return
    this.cached = false
    this.restoring = this.replay !== undefined
    this.recoveryRequested = false
    this.acquire()
    this.announce(true)
  }

  private stop(): void {
    this.stopLeader()
    this.send('goodbye')
    this.wait?.abort()
    this.wait = undefined
    clearTimeout(this.watchdog)
    this.watchdog = undefined
    for (const resolve of this.pending.values()) resolve(false)
  }

  private stopLeader(): void {
    this.leader?.close()
    this.leader = undefined
    clearInterval(this.interval)
    clearTimeout(this.collect)
    const release = this.release
    this.release = undefined
    if (release) {
      this.host.demote()
      release()
    }
  }

  private acquire(steal = false): void {
    if (this.closed || this.cached) return
    this.wait?.abort()
    const waiting = new AbortController()
    this.wait = waiting
    let granted = false
    const request = () => this.locks.request(this.name, steal ? { mode: 'exclusive', steal: true } : { mode: 'exclusive', signal: waiting.signal }, () => {
      if (this.closed || this.cached || waiting.signal.aborted) return
      granted = true
      const recovering = this.seenLeader || steal
      this.seenLeader = true
      this.restoring = false
      this.recoveryRequested = false
      this.leaderId = this.id
      if (recovering) this.host.demote()
      this.hiddenStream = false
      clearTimeout(this.watchdog)
      return new Promise<void>(resolve => {
        this.release = resolve
        this.send('leader')
        this.interval = setInterval(() => this.send('pulse'), Math.min(1000, (this.timeout() ?? 4000) / 4))
        this.collect = setTimeout(() => {
          let oldest = this.replay
          for (const { cursor: position } of this.peers.values()) {
            if (position !== undefined && (oldest === undefined || isLaterEventId(oldest, position))) oldest = position
          }
          this.leader = this.host.lead(oldest)
          this.updateLeader()
          this.publishState()
        }, recovering ? 150 : 0)
      })
    })
    void Promise.resolve().then(() => {
      if (!waiting.signal.aborted) return request()
    }).catch(error => {
      if (granted) {
        this.stopLeader()
        this.leaderId = undefined
        this.restoring = this.replay !== undefined
        this.recoveryRequested = false
      }
      if (!waiting.signal.aborted && !this.closed && !this.cached &&
        !granted && (!record(error) || error.name !== 'AbortError')) {
        this.close()
        this.host.unsupported()
        return
      }
      if (!waiting.signal.aborted && !this.closed && !this.cached) {
        this.announce(granted)
        this.acquire()
      }
    })
  }

  private timeout(): number | undefined {
    const override = this.options.heartbeatTimeoutMs
    if (override === false) return undefined
    return override ?? (this.heartbeatMs === undefined ? 5000 : 2 * this.heartbeatMs + 5000)
  }

  private arm(): void {
    clearTimeout(this.watchdog)
    const timeout = this.timeout()
    if (timeout === undefined || this.release || this.cached || (this.hiddenStream && this.page.hidden)) return
    this.watchdog = setTimeout(() => {
      this.watchdog = undefined
      this.acquire(true)
    }, Math.min(timeout, 2_147_483_647))
  }

  private announce(discover = false): void {
    if (this.cached || this.closed) return
    this.announcedCursor = this.replay
    this.send('peer', { discover, value: { topics: this.topics, cursor: this.replay, hidden: this.options.lifecycle !== false && this.page.hidden === true } })
    if (!this.watchdog && !this.release) this.arm()
  }

  private updateLeader(): void {
    if (!this.leader) return
    const union = new Map<string, Set<string>>()
    for (const { key, events } of [this.topics, ...[...this.peers.values()].map(item => item.topics)].flat()) {
      const combined = union.get(key) ?? new Set()
      union.set(key, combined)
      for (const event of events) combined.add(event)
    }
    this.leader.update([...union].map(([key, events]) => ({ key, events: [...events] })))
    this.leader.hide(this.options.lifecycle !== false && this.page.hidden === true && [...this.peers.values()].every(item => item.hidden))
  }

  private send(type: string, fields: RecordData = {}): boolean {
    try {
      this.bus.postMessage({ v: 1, from: this.id, type, ...fields })
      return true
    } catch {
      return false
    }
  }

  private applyFrame(value: Frame): void {
    const { id, event } = value
    const presence = event.startsWith('murmur.presence.')
    const transient = presence || parseEnvelope(value.data)?.whisper === true
    if (!transient && id !== undefined) {
      if (this.replay !== undefined && !isLaterEventId(id, this.replay)) return
      this.replay = id
    } else if (event === 'murmur.attached') {
      this.replay ??= '0-0'
    }
    if (event !== 'murmur.attached') this.host.frame(value)
  }

  private applyState(value: State): void {
    if (value.stats.connected && value.outcomes.some(outcome => outcome.status === 0)) {
      this.replay ??= value.stats.lastEventId ?? '0-0'
    }
    const heartbeat = value.announcement?.heartbeat
    if (heartbeat !== undefined) this.heartbeatMs = heartbeat * 1000
    this.hiddenStream = value.hidden
    this.host.state(value)
    this.arm()
  }

  private async postWhisper(from: string, key: string, event: string, data: unknown, request?: number): Promise<boolean> {
    const leader = this.leader
    if (!leader) return false
    let result = false
    try { result = await leader.whisper(key, event, data) } catch {}
    if (this.leader !== leader) return false
    if (request !== undefined) this.send('result', { to: from, request, result })
    if (result) {
      const topic = key.replace(/^private:/, 'private-').replace(/^presence:/, 'presence-')
      const value = { event, data: JSON.stringify({ topic, data, whisper: true }) }
      this.send('loop', { except: from, value })
      if (from !== this.id) this.applyFrame(value)
    }
    return result
  }

  private receive(message: unknown): void {
    if (this.closed || this.cached || !record(message) || message.v !== 1 || !tabId(message.from) || message.from === this.id) return
    const { from, type, value } = message
    if (type === 'peer' && peer(value) && (message.discover === undefined || typeof message.discover === 'boolean')) {
      const previous = this.peers.get(from)
      this.peers.set(from, value)
      this.updateLeader()
      if (message.discover || !previous ||
        JSON.stringify(previous.topics.map(topic => topic.key)) !== JSON.stringify(value.topics.map(topic => topic.key))) {
        this.publishState(from)
      }
      return
    }
    if (type === 'goodbye') {
      this.peers.delete(from)
      this.updateLeader()
      if (this.leaderId === from) {
        this.leaderId = undefined
        this.recoveryRequested = false
        this.host.demote()
        this.arm()
      }
      return
    }
    if (type === 'leader' && !this.release) {
      if (this.leaderId !== from) {
        this.host.demote()
        this.recoveryRequested = false
        for (const resolve of this.pending.values()) resolve(false)
      }
      this.leaderId = from
      this.seenLeader = true
      this.announce()
      this.arm()
      return
    }
    if (this.release) {
      if (!this.peers.has(from)) return
      if (type === 'recover' && this.leader && cursor(message.cursor)) {
        this.leader.replayFrom(message.cursor)
        this.send('recovered', { to: from })
      }
      if (type === 'reauthorize' && (message.name === undefined || typeof message.name === 'string')) this.leader?.reauthorize(message.name)
      if (type === 'whisper' && key(message.key) && !message.key.startsWith('public:') &&
        this.peers.get(from)?.topics.some(topic => topic.key === message.key) &&
        typeof message.event === 'string' && message.event.startsWith('client-') &&
        typeof message.request === 'number' && Number.isSafeInteger(message.request)) {
        void this.postWhisper(from, message.key, message.event, message.data, message.request)
      }
      return
    }
    if (!this.leaderId && type === 'state' && state(value) && (message.to === this.id || message.to === undefined)) {
      this.leaderId = from
      this.seenLeader = true
    }
    if (from !== this.leaderId) return
    if (type === 'pulse') {
      this.arm()
      if (this.announcedCursor !== this.replay) this.announce()
    }
    if (type === 'state' && state(value) && (message.to === this.id || message.to === undefined)) {
      if (this.restoring && !this.recoveryRequested && this.replay !== undefined) {
        this.recoveryRequested = this.send('recover', { cursor: this.replay })
      }
      this.applyState(value)
    }
    if (type === 'recovered' && message.to === this.id && this.recoveryRequested) {
      this.restoring = false
      this.recoveryRequested = false
    }
    if (type === 'frame' && frame(value)) {
      this.arm()
      if (!this.restoring) this.applyFrame(value)
    }
    if (type === 'loop' && tabId(message.except) && message.except !== this.id && frame(value)) this.applyFrame(value)
    if (type === 'result' && message.to === this.id && typeof message.request === 'number' && typeof message.result === 'boolean') {
      this.pending.get(message.request)?.(message.result)
    }
  }
}
