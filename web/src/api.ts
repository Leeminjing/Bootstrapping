export class ApiError extends Error {
  constructor(public readonly status: number, message: string) {
    super(message)
  }
}

export const segment = encodeURIComponent
export const projectPath = (project: string) => `/projects/${segment(project)}`

export function params(values: Record<string, string | number | undefined>): string {
  const query = new URLSearchParams()
  Object.entries(values).forEach(([key, value]) => {
    if (value !== undefined && value !== '') query.set(key, String(value))
  })
  return query.size ? `?${query}` : ''
}

export class Api {
  constructor(private readonly token: string) {}

  private async request(path: string, init: RequestInit = {}): Promise<Response> {
    const headers = new Headers(init.headers)
    headers.set('Authorization', `Bearer ${this.token}`)
    const response = await fetch(`/api/v1${path}`, { ...init, headers, cache: 'no-store' })
    if (response.ok) return response
    if (response.status === 401) throw new ApiError(401, '登录已失效，请重新登录。')
    if (response.status === 403) throw new ApiError(403, '当前账号没有访问或执行此操作的权限。')
    const fallback = response.status === 404 ? '记录不存在或无法访问。' : `请求失败（HTTP ${response.status}）。`
    const problem = await response.json().catch(() => null)
    const message = [problem?.message, problem?.detail, problem?.error].find(value => typeof value === 'string')
    throw new ApiError(response.status, message ?? fallback)
  }

  async get<T>(path: string, signal?: AbortSignal): Promise<T> {
    const response = await this.request(path, { signal, headers: { Accept: 'application/json' } })
    return response.json()
  }

  async send<T>(method: 'POST' | 'PUT' | 'PATCH' | 'DELETE', path: string, body?: unknown, idempotencyKey?: string): Promise<T> {
    const response = await this.request(path, {
      method,
      headers: { 'Content-Type': 'application/json', Accept: 'application/json', ...(idempotencyKey ? { 'Idempotency-Key': idempotencyKey } : {}) },
      body: body === undefined ? undefined : JSON.stringify(body),
    })
    if (response.status === 204 || response.headers.get('Content-Length') === '0') return undefined as T
    return response.json()
  }

  async download(path: string, fileName: string): Promise<void> {
    const response = await this.request(path)
    const objectURL = URL.createObjectURL(await response.blob())
    const anchor = document.createElement('a')
    anchor.href = objectURL
    anchor.download = fileName.split(/[\/\\]/).pop() || 'artifact'
    anchor.click()
    window.setTimeout(() => URL.revokeObjectURL(objectURL), 10_000)
  }

  async stream<T>(path: string, signal: AbortSignal, onMessage: (snapshot: T) => void, lastId?: string): Promise<void> {
    const headers = new Headers({ Accept: 'text/event-stream' })
    if (lastId) headers.set('Last-Event-ID', lastId)
    const response = await this.request(path, { signal, headers })
    if (!response.body || !response.headers.get('content-type')?.includes('text/event-stream')) {
      throw new Error('服务未返回进度流。')
    }
    const reader = response.body.pipeThrough(new TextDecoderStream()).getReader()
    let pending = ''
    let data: string[] = []
    try {
      while (!signal.aborted) {
        const { value, done } = await reader.read()
        if (done) break
        pending += value
        let end = pending.indexOf('\n')
        while (end >= 0) {
          const line = pending.slice(0, end).replace(/\r$/, '')
          pending = pending.slice(end + 1)
          if (line.startsWith('data:')) data.push(line.slice(5).replace(/^ /, ''))
          if (line === '' && data.length) {
            onMessage(JSON.parse(data.join('\n')))
            data = []
          }
          end = pending.indexOf('\n')
        }
      }
    } finally {
      await reader.cancel().catch(() => {})
      reader.releaseLock()
    }
  }
}

export function bytesAsBase64(bytes: Uint8Array) {
  const chunks: string[] = []
  for (let offset = 0; offset < bytes.length; offset += 4096) chunks.push(String.fromCharCode(...bytes.subarray(offset, offset + 4096)))
  return btoa(chunks.join(''))
}
