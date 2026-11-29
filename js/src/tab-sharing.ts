import { parseEnvelope } from './envelope.js'
import { isLaterEventId } from './transport.js'
import type { MurmurOptions, MurmurStats } from './client.js'
import type { PresenceError, PresenceMember, PresenceTransition } from './presence.js'

export type Preparation = 'connecting' | 'disconnected' | 'failed'
export type Topic = { key: string; events: string[] }
export type Outcome = { key: string; status: number; denial?: string; members?: PresenceMember[]; position?: string | null; tail?: PresenceTransition[]; presenceFailure?: PresenceError['reason'] }
export type Frame = { event: string; data: string; id?: string }
export type Announcement = { connection_id: string; protocol: string | number; capabilities: string[]; heartbeat?: number }
export type State = {
  stats: MurmurStats
  connectionSupportsTabExclusion?: boolean
  preparation: Preparation
  announcement?: Announcement
  outcomes: Outcome[]
  hidden: boolean
  refreshRoster?: boolean
}
export type Leader = {
  update(topics: Topic[]): void
  state(includeRoster: boolean): State
  hide(hidden: boolean): void
  wake(online: boolean): void
  reauthorize(name?: string): void
  whisper(key: string, event: string, data: unknown): Promise<boolean>
  close(): void
}
type Peer = { topics: Topic[]; cursor?: string; hidden: boolean }
type Host = {
  lead(cursor: string | undefined, denials: Outcome[], epoch: number): Leader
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
  if (!record(value) || !record(value.stats) || typeof value.hidden !== 'boolean' ||
    (value.connectionSupportsTabExclusion !== undefined && typeof value.connectionSupportsTabExclusion !== 'boolean') ||
    (value.refreshRoster !== undefined && typeof value.refreshRoster !== 'boolean')) return false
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
      (outcome.position === undefined || outcome.position === null || cursor(outcome.position)) &&
      (outcome.status === 0 || typeof outcome.denial === 'string') &&
      (outcome.tail === undefined || (Array.isArray(outcome.tail) && outcome.tail.length <= 1024 &&
        outcome.tail.every(item => record(item) && cursor(item.id) && typeof item.joined === 'boolean' &&
          record(item.member) && typeof item.member.id === 'string'))) &&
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
  private readonly peers = new Map<string, Peer & { seen: number }>()
  private readonly history: { frame: Frame; bytes: number }[] = []
  private readonly topicCoverage = new Map<string, string | undefined>()
  private readonly denials = new Map<string, Outcome>()
  private membershipRelease?: () => void
  private membership?: AbortController
  private presencePulse?: ReturnType<typeof setInterval>
  private historyFloor?: string
  private historyBytes = 0
  private lastState?: string
  private epoch = 0
  private term = 0
  private epochOwner = ''
  private probe?: ReturnType<typeof setTimeout>
  private probeVersion = 0
  private takeoverHold?: ReturnType<typeof setTimeout>
  private finishTakeover?: () => void
  private readonly pending = new Map<number, (result: boolean) => void>()
  private requestId = 0
  private leader?: Leader
  private leaderId?: string
  private leaderReady = false
  private readonly authorization = new Map<string | undefined, number | undefined>()
  private readonly collectingPeers = new Set<string>()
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
      page.addEventListener('freeze', this.freeze)
      globalThis.addEventListener?.('online', this.online)
      globalThis.addEventListener?.('pagehide', this.pageHide)
      globalThis.addEventListener?.('pageshow', this.pageShow)
    }
    queueMicrotask(() => {
      this.enter()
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
    if (joined) queueMicrotask(() => {
      if (this.leader && !this.closed && this.ownsLeadership()) this.applyState(this.leader.state(true))
    })
  }

  public publishState(to?: string, refreshRoster = false): void {
    const leader = this.leader
    if (!leader || !this.ownsLeadership()) return
    const snapshot = { ...leader.state(to !== undefined), refreshRoster }
    if (!to) {
      const signature = JSON.stringify(snapshot)
      if (signature === this.lastState) return
      this.lastState = signature
    }
    this.send('state', { value: snapshot, to })
    if (!to) this.applyState(snapshot)
  }

  public publishFrame(value: Frame): void {
    if (!this.leader || !this.ownsLeadership()) return
    this.remember(value)
    this.send('frame', { value })
    this.applyFrame(value)
  }

  public reauthorize(name?: string): void {
    if (this.leader && this.ownsLeadership()) this.leader.reauthorize(name)
    else {
      this.authorization.set(name, undefined)
      this.flushAuthorization()
    }
  }

  private flushAuthorization(): void {
    if (!this.leaderReady) return
    for (const [name, sent] of this.authorization) {
      if (sent !== this.epoch && this.request('reauthorize', { name })) this.authorization.set(name, this.epoch)
    }
  }

  public whisper(key: string, event: string, data: unknown): Promise<boolean> {
    if (this.leader && this.ownsLeadership()) return this.postWhisper(this.id, key, event, data)
    if (!this.leaderId) return Promise.resolve(false)
    const request = ++this.requestId
    return new Promise(resolve => {
      const timer = setTimeout(() => this.pending.get(request)?.(false), this.options.subscriptionTimeoutMs ?? 5000)
      this.pending.set(request, result => {
        clearTimeout(timer)
        this.pending.delete(request)
        resolve(result)
      })
      if (!this.request('whisper', { key, event, data, request })) this.pending.get(request)?.(false)
    })
  }

  public close(): void {
    if (this.closed) return
    this.stop()
    this.closed = true
    this.bus.close()
    this.page.removeEventListener('visibilitychange', this.visibility)
    this.page.removeEventListener('resume', this.resume)
    this.page.removeEventListener('freeze', this.freeze)
    globalThis.removeEventListener?.('online', this.online)
    globalThis.removeEventListener?.('pagehide', this.pageHide)
    globalThis.removeEventListener?.('pageshow', this.pageShow)
  }

  private readonly resume = () => {
    if (this.cached) this.restore()
    this.leader?.wake(false)
    this.arm()
  }

  private readonly freeze = () => this.suspend()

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
    this.suspend()
  }

  private suspend(): void {
    if (this.cached || this.closed) return
    this.cached = true
    this.stop()
    this.leaderId = undefined
    this.host.demote()
  }

  private readonly pageShow = (event: PageTransitionEvent) => {
    if (event.persisted && this.cached) this.restore()
  }

  private restore(): void {
    this.cached = false
    this.restoring = this.replay !== undefined
    this.recoveryRequested = false
    this.enter()
  }

  /** Holds a browser-owned liveness marker and refreshes the advertised cursor. */
  private enter(): void {
    if (this.closed || this.cached) return
    const controller = this.membership = new AbortController()
    void Promise.resolve().then(() => this.locks.request(this.name + ':tab:' + this.id,
      { mode: 'exclusive', signal: controller.signal }, () => {
        if (controller.signal.aborted) return
        return new Promise<void>(resolve => {
          this.membershipRelease = resolve
          this.acquire()
          this.announce(true)
          this.presencePulse = setInterval(() => {
            this.announce()
            if (this.release) void this.prunePeers()
          }, 1000)
        })
      })).catch(() => {
      if (controller.signal.aborted || this.closed) return
      this.close()
      this.host.unsupported()
    })
  }

  private async prunePeers(): Promise<void> {
    const peers = [...this.peers]
    let live: Set<string> | undefined
    if (typeof this.locks.query === 'function') {
      try {
        const snapshot = await this.locks.query()
        if (snapshot.held) live = new Set(snapshot.held.flatMap(({ name }) => name === undefined ? [] : [name]))
      } catch {}
    }
    for (const [id, peer] of peers) {
      if (this.peers.get(id) !== peer) continue
      if (live ? !live.has(this.name + ':tab:' + id) : Date.now() - peer.seen > (peer.hidden ? 90_000 : 8000)) this.removePeer(id)
    }
  }

  private removePeer(id: string): void {
    this.peers.delete(id)
    this.collectingPeers.delete(id)
    this.updateLeader()
    if (this.leaderId === id) {
      this.leaderId = undefined
      this.leaderReady = false
      this.recoveryRequested = false
      this.host.demote()
      for (const resolve of this.pending.values()) resolve(false)
      this.arm()
    }
  }

  private stop(): void {
    this.stopLeader()
    this.send('goodbye')
    clearTimeout(this.takeoverHold)
    this.finishTakeover?.()
    this.finishTakeover = undefined
    this.membership?.abort()
    this.membershipRelease?.()
    this.membershipRelease = undefined
    clearInterval(this.presencePulse)
    clearTimeout(this.probe)
    this.probe = undefined
    this.probeVersion++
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
      this.leaderReady = false
      this.collectingPeers.clear()
      this.epoch = this.term = Math.max(this.epoch + 1, Date.now())
      this.epochOwner = this.id
      this.lastState = undefined
      this.history.length = 0
      this.topicCoverage.clear()
      this.historyBytes = 0
      this.historyFloor = undefined
      if (recovering) {
        this.host.demote()
        for (const resolve of this.pending.values()) resolve(false)
      }
      this.hiddenStream = false
      clearTimeout(this.watchdog)
      return new Promise<void>(resolve => {
        this.release = resolve
        this.send('leader')
        this.interval = setInterval(() => {
          this.send('pulse')
          this.publishState()
        }, Math.min(1000, (this.timeout() ?? 4000) / 4))
        const term = this.term
        this.collect = setTimeout(async () => {
          await this.prunePeers()
          if (!this.release || this.term !== term || this.epoch !== term) return
          let oldest = this.replay
          for (const { cursor: position } of this.peers.values()) {
            if (position !== undefined && (oldest === undefined || isLaterEventId(oldest, position))) oldest = position
          }
          const wanted = new Set([this.topics, ...[...this.peers.values()].map(peer => peer.topics)].flat().map(topic => topic.key))
          const denials = [...this.denials.values()].filter(outcome => {
            const name = outcome.key.startsWith('public:')
              ? outcome.key.slice('public:'.length).replace(/^(private-|presence-)/, '')
              : outcome.key.slice(outcome.key.indexOf(':') + 1)
            return wanted.has(outcome.key) && !this.authorization.has(undefined) && !this.authorization.has(name)
          })
          this.authorization.clear()
          this.historyFloor = oldest
          this.leader = this.host.lead(oldest, denials, this.term)
          this.updateLeader(true)
          this.leaderReady = true
          this.send('leader', { ready: true })
          for (const id of this.collectingPeers) this.publishState(id)
          this.collectingPeers.clear()
          this.publishState()
        }, recovering ? 150 : 0)
      })
    })
    void Promise.resolve().then(() => {
      if (!waiting.signal.aborted) return request()
    }).catch(error => {
      if (granted) {
        this.stopLeader()
        if (this.leaderId === this.id) {
          this.leaderId = undefined
          this.leaderReady = false
        }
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
    clearTimeout(this.probe)
    this.watchdog = undefined
    this.probe = undefined
    const version = ++this.probeVersion
    const timeout = this.timeout()
    if (timeout === undefined || this.release || this.cached || (this.hiddenStream && this.page.hidden)) return
    this.watchdog = setTimeout(() => {
      this.watchdog = undefined
      this.request('probe')
      const grace = 100 + parseInt(this.id.slice(-4), 16) % 250
      this.probe = setTimeout(() => this.tryTakeover(version), grace)
    }, Math.min(timeout, 2_147_483_647))
  }

  /** Lets at most one contender steal while peers learn about the new leader. */
  private tryTakeover(version: number): void {
    const current = () => version === this.probeVersion && !this.closed && !this.cached && !this.release
    void this.locks.request(this.name + ':takeover', { mode: 'exclusive', ifAvailable: true }, lock => {
      if (!current()) return
      if (!lock) {
        this.arm()
        return
      }
      this.acquire(true)
      return new Promise<void>(resolve => {
        this.finishTakeover = resolve
        this.takeoverHold = setTimeout(() => {
          this.finishTakeover = undefined
          resolve()
        }, 500)
      })
    }).catch(() => {
      if (current()) this.arm()
    })
  }

  private announce(discover = false): void {
    if (this.cached || this.closed || !this.membershipRelease) return
    this.send('peer', { discover, value: { topics: this.topics, cursor: this.replay, hidden: this.options.lifecycle !== false && this.page.hidden === true } })
    if (!this.watchdog && !this.probe && !this.release) this.arm()
  }

  private ownsLeadership(): boolean {
    return this.term === this.epoch && this.leaderId === this.id
  }

  private updateLeader(initial = false): void {
    if (!this.leader || !this.ownsLeadership()) return
    const union = new Map<string, Set<string>>()
    for (const { key, events } of [this.topics, ...[...this.peers.values()].map(item => item.topics)].flat()) {
      const combined = union.get(key) ?? new Set()
      union.set(key, combined)
      for (const event of events) combined.add(event)
    }
    for (const key of this.topicCoverage.keys()) {
      if (!union.has(key)) this.topicCoverage.delete(key)
    }
    for (const key of union.keys()) {
      if (!this.topicCoverage.has(key)) this.topicCoverage.set(key, initial ? undefined : (this.replay ?? '0-0'))
    }
    this.leader.update([...union].map(([key, events]) => ({ key, events: [...events] })))
    this.leader.hide(this.options.lifecycle !== false && this.page.hidden === true && [...this.peers.values()].every(item => item.hidden))
  }

  private send(type: string, fields: RecordData = {}): boolean {
    try {
      this.bus.postMessage({ v: 1, from: this.id, type, epoch: this.term, ...fields })
      return true
    } catch {
      return false
    }
  }

  private applyFrame(value: Frame): void {
    const { id, event } = value
    const transient = event === 'murmur.presence.members' || event === 'murmur.presence.failed' ||
      parseEnvelope(value.data)?.whisper === true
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
    this.denials.clear()
    for (const outcome of value.outcomes) {
      if (outcome.status !== 0) this.denials.set(outcome.key, outcome)
    }
    this.host.state(value)
    this.arm()
  }

  private request(type: string, fields: RecordData = {}): boolean {
    return this.leaderId !== undefined && this.send(type, { ...fields, to: this.leaderId, epoch: this.epoch })
  }

  /** Buffers durable frames so individual tabs can recover without reopening SSE. */
  private remember(value: Frame): void {
    const id = value.id
    if (value.event === 'murmur.gap') {
      this.history.length = 0
      this.historyBytes = 0
      this.historyFloor = undefined
      return
    }
    if (value.event === 'murmur.attached' && !id && this.history.length === 0) this.historyFloor ??= '0-0'
    const newest = this.history.at(-1)?.frame.id
    if (id && newest && !isLaterEventId(id, newest)) return
    if (!id || value.event === 'murmur.presence.members' || value.event === 'murmur.presence.failed' ||
      parseEnvelope(value.data)?.whisper || (this.historyFloor && !isLaterEventId(id, this.historyFloor))) return
    if (value.event === 'murmur.attached' && this.history.length === 0) {
      this.historyFloor ??= id
      return
    }
    const bytes = 3 * (value.event.length + value.data.length + id.length) + 64
    this.history.push({ frame: value, bytes })
    this.historyBytes += bytes
    while (this.history.length > 256 || this.historyBytes > 512 * 1024) {
      const removed = this.history.shift()!
      this.historyFloor = removed.frame.id
      this.historyBytes -= removed.bytes
    }
  }

  private recover(to: string, position: string, interrupted = false): void {
    const behind = this.replay !== undefined && isLaterEventId(this.replay, position)
    const uncovered = this.peers.get(to)?.topics.some(({ key }) => {
      const start = this.topicCoverage.get(key)
      return start !== undefined && !isLaterEventId(position, start)
    })
    const gap = interrupted || uncovered === true || (behind && (this.historyFloor === undefined || isLaterEventId(this.historyFloor, position)))
    const frames = gap ? [] : this.history.map(({ frame }) => frame).filter(frame => frame.id && isLaterEventId(frame.id, position))
    this.send('recovered', { to, frames, gap, cursor: this.replay })
    this.publishState(to, true)
  }

  private async postWhisper(from: string, key: string, event: string, data: unknown, request?: number): Promise<boolean> {
    const leader = this.leader
    if (!leader || !this.ownsLeadership()) return false
    let result = false
    try { result = await leader.whisper(key, event, data) } catch {}
    if (this.leader !== leader || !this.ownsLeadership()) return false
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
      const returning = this.leader && this.ownsLeadership() && !previous && message.discover !== true && value.cursor !== undefined
      const interrupted = returning && value.topics.some(({ key }) => !this.topicCoverage.has(key))
      if (this.release && !this.leader && this.ownsLeadership()) this.collectingPeers.add(from)
      this.peers.set(from, { ...value, seen: Date.now() })
      if (!previous || previous.hidden !== value.hidden || JSON.stringify(previous.topics) !== JSON.stringify(value.topics)) {
        this.updateLeader()
      }
      if (message.discover || !previous ||
        JSON.stringify(previous.topics.map(topic => topic.key)) !== JSON.stringify(value.topics.map(topic => topic.key))) {
        this.publishState(from)
      }
      if (returning && value.cursor !== undefined) this.recover(from, value.cursor, interrupted)
      return
    }
    if (type === 'goodbye') {
      this.removePeer(from)
      return
    }
    const epoch = message.epoch
    if (typeof epoch !== 'number' || !Number.isSafeInteger(epoch) || epoch < 1) return
    const validState = type === 'state' && (message.to === undefined || message.to === this.id) && state(value)
    const discovery = !this.leaderId && (validState || (type === 'frame' && message.to === undefined && frame(value)))
    if ((type === 'leader' || discovery || (validState && message.to === this.id)) &&
      (epoch > this.epoch || (epoch === this.epoch && from >= this.epochOwner))) {
      const changed = this.leaderId !== from || this.epoch !== epoch
      this.epoch = epoch
      this.epochOwner = from
      this.leaderId = from
      this.seenLeader = true
      if (changed) {
        this.host.demote()
        this.leaderReady = false
        this.recoveryRequested = false
        for (const resolve of this.pending.values()) resolve(false)
        this.announce()
      }
      this.arm()
      if (type === 'leader') {
        if (message.ready === true) {
          this.leaderReady = true
          this.flushAuthorization()
        }
        return
      }
    }
    if (this.release) {
      if (message.to !== this.id || epoch !== this.term || this.term !== this.epoch ||
        this.leaderId !== this.id || !this.peers.has(from)) return
      if (type === 'probe') this.send('pulse', { to: from })
      if (type === 'recover' && this.leader && cursor(message.cursor)) this.recover(from, message.cursor)
      if (type === 'reauthorize' && this.leader && (message.name === undefined || typeof message.name === 'string')) {
        this.leader.reauthorize(message.name)
        this.publishState()
        this.send('reauthorized', { to: from, name: message.name })
      }
      if (type === 'whisper' && key(message.key) && !message.key.startsWith('public:') &&
        this.peers.get(from)?.topics.some(topic => topic.key === message.key) &&
        typeof message.event === 'string' && message.event.startsWith('client-') &&
        typeof message.request === 'number' && Number.isSafeInteger(message.request)) {
        void this.postWhisper(from, message.key, message.event, message.data, message.request)
      }
      return
    }
    if (from !== this.leaderId || epoch !== this.epoch || (message.to !== undefined && message.to !== this.id)) return
    this.arm()
    if (type === 'reauthorized' && message.to === this.id && (message.name === undefined || typeof message.name === 'string') &&
      this.authorization.get(message.name) === epoch) this.authorization.delete(message.name)
    if (type === 'state' && state(value) && (message.to === this.id || message.to === undefined)) {
      this.leaderReady = true
      this.flushAuthorization()
      if (this.restoring && !this.recoveryRequested && this.replay !== undefined) {
        this.recoveryRequested = this.request('recover', { cursor: this.replay })
      }
      this.applyState(value)
    }
    if (type === 'recovered' && message.to === this.id &&
      typeof message.gap === 'boolean' && Array.isArray(message.frames) && message.frames.length <= 256 &&
      message.frames.every(frame) && (message.cursor === undefined || cursor(message.cursor))) {
      this.restoring = false
      this.recoveryRequested = false
      if (message.gap) {
        this.host.frame({ event: 'murmur.gap', data: '{}' })
        if (message.cursor && (this.replay === undefined || isLaterEventId(message.cursor, this.replay))) this.replay = message.cursor
      } else {
        for (const value of message.frames) this.applyFrame(value)
      }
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
