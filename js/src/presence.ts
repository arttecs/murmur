import { Channel } from './channel.js'
import { invokeListener } from './invoke-listener.js'
import { isLaterEventId } from './transport.js'

export type PresenceMember = { id: string; info?: unknown }
export type PresenceError = { reason: 'full' | 'unavailable' | 'unsupported' }

export const presencePrefix = 'presence-'
export const presenceEvents = [
  'murmur.presence.members',
  'murmur.presence.joined',
  'murmur.presence.left',
  'murmur.presence.failed',
] as const

export type PresenceTransition = { id: string; member: PresenceMember; joined: boolean }
type Snapshot = { position: string | null; part: number; members: Map<string, PresenceMember> }

/** Compares member info as JSON values. */
function equalInfo(left: unknown, right: unknown): boolean {
  if (left === right) return true
  if (left === null || right === null || typeof left !== 'object' || typeof right !== 'object' ||
    Array.isArray(left) !== Array.isArray(right)) return false
  const entries = Object.entries(left)
  const other = right as Record<string, unknown>
  return entries.length === Object.keys(other).length &&
    entries.every(([key, value]) => Object.hasOwn(other, key) && equalInfo(value, other[key]))
}

/** Checks the wire member shape. */
function isMember(value: unknown): value is PresenceMember {
  return value !== null && typeof value === 'object' && 'id' in value && typeof value.id === 'string'
}

/** Applies a transition by member ID. */
function apply(members: Map<string, PresenceMember>, { member, joined }: PresenceTransition): void {
  if (joined) members.set(member.id, member)
  else members.delete(member.id)
}

/** A token-authorized topic with a server-provided member list. */
export class PresenceChannel extends Channel {
  protected list = new Map<string, PresenceMember>()
  protected readonly tail = new Map<string, PresenceTransition>()
  protected position: string | null = null
  protected snapshot?: Snapshot
  protected initialized = false
  protected readonly hereCallbacks = new Set<(members: PresenceMember[]) => void>()
  protected readonly joiningCallbacks = new Set<(member: PresenceMember) => void>()
  protected readonly leavingCallbacks = new Set<(member: PresenceMember) => void>()
  protected readonly presenceErrors = new Set<(error: PresenceError) => void>()

  /**
   * Reports whether a complete roster is available.
   *
   * @internal
   */
  public get hasRoster(): boolean {
    return this.initialized
  }

  /**
   * Exports the snapshot position and transitions retained by this roster.
   *
   * @internal
   */
  public rosterHistory(): { position: string | null; tail: PresenceTransition[] } {
    return { position: this.position, tail: [...this.tail.values()] }
  }

  /**
   * Reconciles a transferred roster while retaining its transition history.
   *
   * @internal
   */
  public receiveRoster(members: PresenceMember[], position: string | null, tail: PresenceTransition[]): void {
    let through = position
    for (const transition of tail) {
      if (through === null || isLaterEventId(transition.id, through)) through = transition.id
    }
    this.receiveSnapshot({ part: 0, members, position: through })
    for (const transition of tail) this.tail.set(transition.id, transition)
    if (this.tail.size > 1024) {
      const ids = [...this.tail.keys()].sort((left, right) => isLaterEventId(left, right) ? 1 : -1)
      for (const id of ids.slice(0, ids.length - 1024)) this.tail.delete(id)
    }
  }

  /** Returns a copy of the current members in list order. */
  public members(): PresenceMember[] {
    return structuredClone([...this.list.values()])
  }

  /** Delivers the initial roster, or queues a copy of an already initialized roster. */
  public here(callback: (members: PresenceMember[]) => void): this {
    if (this.hereCallbacks.has(callback)) return this
    this.hereCallbacks.add(callback)
    if (this.initialized) {
      queueMicrotask(() => {
        if (this.initialized && this.hereCallbacks.has(callback)) invokeListener(callback, this.members())
      })
    }
    return this
  }

  /** Registers a callback for newly added members and replacement info. */
  public joining(callback: (member: PresenceMember) => void): this {
    this.joiningCallbacks.add(callback)
    return this
  }

  /** Registers a callback for removed members and superseded info. */
  public leaving(callback: (member: PresenceMember) => void): this {
    this.leavingCallbacks.add(callback)
    return this
  }

  /** Registers a callback for presence availability errors. */
  public presenceError(callback: (error: PresenceError) => void): this {
    this.presenceErrors.add(callback)
    return this
  }

  /** @internal */
  public reportPresenceError(reason: PresenceError['reason']): void {
    for (const callback of this.presenceErrors) invokeListener(callback, { reason })
  }

  /** @internal */
  public discardPartialSnapshot(): void {
    this.snapshot = undefined
  }

  /** @internal */
  public clearMembers(): void {
    this.list.clear()
    this.tail.clear()
    this.position = null
    this.snapshot = undefined
    this.initialized = false
  }

  public override authorizationDenied(status: number): void {
    this.clearMembers()
    super.authorizationDenied(status)
  }

  public override detach(): void {
    this.clearMembers()
    this.hereCallbacks.clear()
    this.joiningCallbacks.clear()
    this.leavingCallbacks.clear()
    this.presenceErrors.clear()
    super.detach()
  }

  /** @internal */
  public receivePresence(event: string, frame: Record<string, unknown>, id?: string): void {
    const [members, joined, left, failed] = presenceEvents
    if (event === members) {
      this.receiveSnapshot(frame)
    } else if (event === failed) {
      if (frame.reason === 'full' || frame.reason === 'unavailable') this.reportPresenceError(frame.reason)
    } else if ((event === joined || event === left) && id !== undefined && isMember(frame.data)) {
      if ((this.position !== null && !isLaterEventId(id, this.position)) || this.tail.has(id)) return
      const transition = { id, member: frame.data, joined: event === joined }
      this.tail.set(id, transition)
      if (this.tail.size > 1024) {
        const oldest = this.tail.keys().next()
        if (!oldest.done) this.tail.delete(oldest.value)
      }
      if (!this.initialized) return
      const previous = this.list.get(transition.member.id)
      apply(this.list, transition)
      if (transition.joined) {
        if (previous === undefined || !equalInfo(previous.info, transition.member.info)) {
          if (previous !== undefined) this.notify(this.leavingCallbacks, previous)
          this.notify(this.joiningCallbacks, transition.member)
        }
      } else if (previous !== undefined) {
        this.notify(this.leavingCallbacks, previous)
      }
    }
  }

  protected receiveSnapshot({ part, members, more, position }: Record<string, unknown>): void {
    if (part === 0) this.snapshot = undefined
    if ((position !== null && (typeof position !== 'string' || !/^\d+-\d+$/.test(position))) ||
      !Array.isArray(members) || !members.every(isMember)) return
    if (part === 0) this.snapshot = { position, part: 0, members: new Map() }
    const snapshot = this.snapshot
    if (!snapshot || snapshot.part !== part || snapshot.position !== position) return
    for (const member of members) snapshot.members.set(member.id, member)
    snapshot.part++
    if (more === true) return

    this.snapshot = undefined
    this.position = position
    const next = snapshot.members
    if (position === null) {
      this.tail.clear()
    } else {
      const transitions = [...this.tail.values()].filter(({ id }) => isLaterEventId(id, position))
      transitions.sort((left, right) => isLaterEventId(left.id, right.id) ? 1 : -1)
      for (const transition of transitions) apply(next, transition)
    }
    const previous = this.list
    this.list = next
    if (!this.initialized) {
      this.initialized = true
      for (const callback of [...this.hereCallbacks]) {
        if (this.initialized && this.hereCallbacks.has(callback)) invokeListener(callback, this.members())
      }
      return
    }
    for (const member of previous.values()) {
      const replacement = next.get(member.id)
      if (!replacement || !equalInfo(member.info, replacement.info)) this.notify(this.leavingCallbacks, member)
    }
    for (const member of next.values()) {
      const old = previous.get(member.id)
      if (!old || !equalInfo(old.info, member.info)) this.notify(this.joiningCallbacks, member)
    }
  }

  protected notify(callbacks: Set<(member: PresenceMember) => void>, member: PresenceMember): void {
    for (const callback of callbacks) invokeListener(callback, structuredClone(member))
  }
}
