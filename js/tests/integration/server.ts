import { Buffer } from 'node:buffer'
import { spawn } from 'node:child_process'
import { createHmac, randomBytes } from 'node:crypto'
import { createServer, type Server as TcpServer, type Socket } from 'node:net'
import { fileURLToPath } from 'node:url'
import { expect, vi } from 'vitest'

/** The shared signing secret for this run's test server. */
const secret = randomBytes(32).toString('hex')

/** The CLI entry point for the real Murmur server. */
const serverScript = fileURLToPath(new URL('../../../tests/Support/serve.php', import.meta.url))

/** Binds a local server on an available port. */
export async function listen(server: TcpServer): Promise<number> {
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject)
    server.listen(0, '127.0.0.1', () => {
      server.removeListener('error', reject)
      resolve()
    })
  })
  const address = server.address()
  if (address === null || typeof address === 'string') {
    throw new Error('Expected a local TCP address')
  }
  return address.port
}

/** Stops a Node server and closes its HTTP connections when applicable. */
export function close(server: TcpServer & { closeAllConnections?: () => void }): Promise<void> {
  return new Promise(resolve => {
    server.close(() => resolve())
    server.closeAllConnections?.()
  })
}

/** Starts Murmur and waits for its listening address. */
export async function startMurmur(heartbeatSeconds = 20, replayDelaySeconds?: number, redisUrl?: string): Promise<{ address: string; stop: () => Promise<void> }> {
  const socket = createServer()
  let port: number
  try {
    port = await listen(socket)
  } finally {
    await close(socket)
  }

  const args = [serverScript, String(port), secret, `http://127.0.0.1:${port}`, String(heartbeatSeconds)]
  if (replayDelaySeconds !== undefined || redisUrl !== undefined) args.push(String(replayDelaySeconds ?? 0))
  if (redisUrl !== undefined) args.push(redisUrl)
  const child = spawn('php', args, { stdio: ['ignore', 'pipe', 'pipe'] })
  const closed = new Promise<void>(resolve => child.once('close', () => resolve()))
  let stdout = ''
  let stderr = ''
  let startupError: Error | undefined
  child.on('error', error => { startupError = error })
  child.stdout.setEncoding('utf8').on('data', (chunk: string) => { stdout += chunk })
  child.stderr.setEncoding('utf8').on('data', (chunk: string) => { stderr += chunk })

  /** Requests graceful shutdown and forces exit if the child stalls. */
  async function stop(): Promise<void> {
    if (child.kill('SIGTERM')) {
      try {
        await vi.waitUntil(() => child.exitCode !== null || child.signalCode !== null, {
          timeout: 1500,
          interval: 20,
        })
      } catch {
        child.kill('SIGKILL')
      }
    }
    await closed
  }

  const address = `http://127.0.0.1:${port}`
  try {
    await vi.waitUntil(() => stdout.includes('\n') || startupError !== undefined ||
      child.exitCode !== null || child.signalCode !== null, { timeout: 5000, interval: 20 })
    expect(stdout.trim()).toBe(address)
    return { address, stop }
  } catch (error) {
    await stop()
    const diagnostic = startupError?.message ?? (stderr.trim() || stdout.trim())
    throw new Error(`Murmur did not start${diagnostic ? ': ' + diagnostic : ''}`, { cause: error })
  }
}

/** Issues a subscription token and its Unix expiration timestamp. */
export function tokenFor(topics: string[], ttl: number, member?: { id: string; info?: unknown }): { token: string; expires_at: number } {
  const exp = Math.floor(Date.now() / 1000) + ttl
  const header = Buffer.from(JSON.stringify({ typ: 'JWT', alg: 'HS256' })).toString('base64url')
  const claims = Buffer.from(JSON.stringify({ topics, exp, member })).toString('base64url')
  const unsigned = `${header}.${claims}`
  const signature = createHmac('sha256', secret).update(unsigned).digest('base64url')
  return { token: `${unsigned}.${signature}`, expires_at: exp }
}

/** Signs a publish request and returns the server-assigned event ID. */
export async function publish(address: string, topic: string, event: string, data: unknown, except?: string): Promise<string> {
  const timestamp = String(Math.floor(Date.now() / 1000))
  const body = JSON.stringify({ topic, event, data, except })
  const signature = createHmac('sha256', secret).update(`${timestamp}.${body}`).digest('hex')
  const response = await fetch(`${address}/publish`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'X-Murmur-Timestamp': timestamp,
      'X-Murmur-Signature': signature,
    },
    body,
    signal: AbortSignal.timeout(3000),
  })
  expect(response.status).toBe(202)
  const result: unknown = await response.json()
  if (result === null || typeof result !== 'object' || !('id' in result) || typeof result.id !== 'string') {
    throw new Error('Murmur returned an invalid publish response')
  }
  expect(result.id).toMatch(/^\d+-\d+$/)
  return result.id
}

/** Controls the sample and live reply order for the mixed-attachment integration case. */
export async function startMixedRedis() {
  type Reply = string | number | Reply[]
  const encode = (value: Reply): string => {
    if (Array.isArray(value)) return `*${value.length}\r\n${value.map(encode).join('')}`
    if (typeof value === 'number') return `:${value}\r\n`
    return `$${value.length}\r\n${value}\r\n`
  }
  const entry = (id: string, topic: string, data: string): Reply[] =>
    [id, ['topic', topic, 'name', 'updated', 'data', JSON.stringify(data)]]
  const history = entry('10-1', 'old', 'history')
  const suppressed = entry('10-2', 'new', 'suppressed')
  const ordinary = entry('10-3', 'old', 'ordinary')
  const later = entry('10-4', 'new', 'later')
  let tailQueries = 0
  let reader: Socket | undefined
  let available = [history, suppressed, ordinary]
  const requestedRanges: string[] = []
  const server = createServer(socket => {
    let pending = ''
    socket.setEncoding('utf8').on('data', chunk => {
      pending += chunk
      for (;;) {
        const lines = pending.split('\r\n')
        const count = Number(lines[0]?.slice(1))
        if (!count || lines.length < 2 * count + 2) return
        const args = lines.slice(1, 2 * count + 1).filter((_, index) => index % 2 === 1)
        pending = lines.slice(2 * count + 1).join('\r\n')
        switch (args[0]?.toUpperCase()) {
          case 'XREVRANGE':
            socket.write(encode([tailQueries++ === 0 ? history : available.at(-1)!]))
            break
          case 'XREAD':
            if (args.at(-1) === '10-1') reader = socket
            break
          case 'XRANGE':
            requestedRanges.push(args[2]!)
            socket.write(encode(available.filter(row => String(row[0]) > args[2]!.slice(1))))
            break
          case 'XINFO':
            socket.write(encode(['first-entry', history, 'entries-added', available.length, 'length', available.length]))
            break
          default:
            socket.write('-ERR Unexpected test command\r\n')
        }
      }
    })
  })
  const port = await listen(server)
  return {
    url: `redis://127.0.0.1:${port}`,
    requestedRanges,
    get samples() { return tailQueries - 1 },
    dispatch() {
      expect(reader).toBeDefined()
      reader!.write(encode([['test', [suppressed, ordinary]]]))
    },
    publishAfterMarker() {
      available = [...available, later]
    },
    stop: () => close(server),
  }
}
