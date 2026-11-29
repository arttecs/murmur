type Request = {
  grant: () => void
  reject: (error: unknown) => void
}

/** Coordinates exclusive requests across simulated browser tabs. */
export class FakeLocks {
  private readonly held = new Map<string, Request>()
  private readonly pending = new Map<string, Request[]>()

  public deferRevocation?: (revoke: () => void) => void

  public get busy(): boolean {
    return this.held.size > 0 || [...this.pending.values()].some(queue => queue.length > 0)
  }

  public async query(): Promise<LockManagerSnapshot> {
    return { held: [...this.held.keys()].map(name => ({ name, mode: 'exclusive' })), pending: [] }
  }

  public discard(name: string): void {
    this.held.delete(name)
    this.pending.get(name)?.shift()?.grant()
  }

  public request(name: string, options: LockOptions, callback: LockGrantedCallback<unknown>): Promise<unknown> {
    if (options.steal && options.signal) return Promise.reject(new DOMException('Cannot cancel a steal', 'NotSupportedError'))
    return new Promise((resolve, reject) => {
      const queue = this.pending.get(name) ?? []
      this.pending.set(name, queue)
      const abort = () => {
        const index = queue.indexOf(request)
        if (index !== -1) queue.splice(index, 1)
        reject(options.signal?.reason)
      }
      const request: Request = {
        reject,
        grant: () => {
          options.signal?.removeEventListener('abort', abort)
          this.held.set(name, request)
          const finish = () => {
            if (this.held.get(name) !== request) return
            this.held.delete(name)
            queue.shift()?.grant()
          }
          void Promise.resolve().then(() => callback({ name, mode: 'exclusive' })).then(
            value => { finish(); resolve(value) },
            error => { finish(); reject(error) },
          )
        },
      }
      if (options.signal?.aborted) { abort(); return }
      if (options.steal) {
        const former = this.held.get(name)
        if (former) {
          const revoke = () => former.reject(new DOMException('Lock stolen', 'AbortError'))
          if (this.deferRevocation) this.deferRevocation(revoke)
          else revoke()
        }
        request.grant()
      } else if (!this.held.has(name)) {
        request.grant()
      } else if (options.ifAvailable) {
        void Promise.resolve().then(() => callback(null)).then(resolve, reject)
      } else {
        options.signal?.addEventListener('abort', abort, { once: true })
        queue.push(request)
      }
    })
  }
}
