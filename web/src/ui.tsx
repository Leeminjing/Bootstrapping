import { useCallback, useEffect, useState, type FormEvent, type ReactNode } from 'react'
import { Api, ApiError, params, segment } from './api'

export interface PageProps {
  api: Api
  project: string
  role: string
  parts: string[]
  refreshProjects?: () => void
}

export const canOperate = (role: string) => role === 'operate' || role === 'manage'
export const route = (project: string, ...parts: string[]) => `#/${[project, ...parts].map(segment).join('/')}`
export const messageOf = (error: unknown) => error instanceof Error ? error.message : '发生未知错误。'

export function useRemote<T>(api: Api, path?: string) {
  const [generation, setGeneration] = useState(0)
  const [state, setState] = useState<{ path: string, value?: T, error: string, loading: boolean }>()
  const setValue = useCallback((value: T) => {
    if (path) setState({ path, value, error: '', loading: false })
  }, [path])
  useEffect(() => {
    if (!path) return
    const controller = new AbortController()
    setState(previous => ({ path, value: previous?.path === path ? previous.value : undefined, error: '', loading: true }))
    api.get<T>(path, controller.signal).then(value => {
      if (!controller.signal.aborted) setValue(value)
    }).catch(error => {
      if (!controller.signal.aborted) setState({ path, error: messageOf(error), loading: false })
    })
    return () => controller.abort()
  }, [api, path, generation, setValue])
  const selected = state?.path === path ? state : undefined
  return {
    value: selected?.value, setValue, error: selected?.error ?? '',
    loading: Boolean(path) && (selected?.loading ?? true), reload: () => setGeneration(value => value + 1),
  }
}

export function useKeyset<T>(api: Api, path: string, key: (value: T) => string, parameter = 'after') {
  const [cursors, setCursors] = useState<string[]>([])
  const limit = 50
  const remote = useRemote<T[]>(api, path + params({ limit, [parameter]: cursors.at(-1) }))
  const next = remote.value?.length === limit ? key(remote.value[limit - 1]) : undefined
  return {
    ...remote,
    next: next ? () => setCursors(values => [...values, next]) : undefined,
    previous: cursors.length ? () => setCursors(values => values.slice(0, -1)) : undefined,
  }
}

export function PageButtons({ previous, next }: { previous?: () => void, next?: () => void }) {
  if (!previous && !next) return null
  return <div className="pagination">
    {previous && <button type="button" className="subtle" onClick={previous}>上一页</button>}
    {next && <button type="button" className="secondary" onClick={next}>下一页</button>}
  </div>
}

export function useRunning<T>(api: Api, path: string, isRunning: (value: T) => boolean) {
  const remote = useRemote<T>(api, path)
  const [connection, setConnection] = useState<'live' | 'connecting' | 'paused'>('connecting')
  const active = remote.value !== undefined && isRunning(remote.value)
  const { setValue } = remote
  useEffect(() => {
    if (!active) return
    const controller = new AbortController()
    let timeout = 0
    const refresh = async () => {
      try {
        const snapshot = await api.get<T>(path, controller.signal)
        if (!controller.signal.aborted) setValue(snapshot)
      } catch {
        if (controller.signal.aborted) return
      }
      try {
        await api.stream<T>(`${path}/events`, controller.signal, snapshot => {
          if (controller.signal.aborted) return
          setConnection('live')
          setValue(snapshot)
        })
      } catch (error) {
        if (error instanceof ApiError && [401, 403, 404].includes(error.status)) {
          if (!controller.signal.aborted) setConnection('paused')
          return
        }
      }
      if (!controller.signal.aborted) {
        setConnection('connecting')
        timeout = window.setTimeout(refresh, 2500)
      }
    }
    setConnection('connecting')
    void refresh()
    return () => {
      controller.abort()
      window.clearTimeout(timeout)
    }
  }, [active, api, path, setValue])
  return { ...remote, connection: active ? connection : undefined }
}

export function useAction() {
  const [pending, setPending] = useState(false)
  const [error, setError] = useState('')
  const [success, setSuccess] = useState('')
  async function perform(action: () => Promise<void>, completed = '') {
    setPending(true)
    setError('')
    setSuccess('')
    try {
      await action()
      setSuccess(completed)
    } catch (error) {
      setError(messageOf(error))
    } finally {
      setPending(false)
    }
  }
  return { pending, error, success, perform }
}

export function heading(event: FormEvent<HTMLFormElement>) {
  event.preventDefault()
  return new FormData(event.currentTarget)
}

export const input = (data: FormData, field: string) => String(data.get(field) ?? '').trim()

export function jsonField<T>(data: FormData, field: string, label: string, fallback?: T): T {
  const value = input(data, field)
  if (!value && fallback !== undefined) return fallback
  try {
    return JSON.parse(value)
  } catch {
    throw new Error(`请为「${label}」输入有效的 JSON。`)
  }
}

export function Header({ title, children, intro }: { title: string, children?: ReactNode, intro?: ReactNode }) {
  return <header className="page-heading">
    <div><h1>{title}</h1>{intro && <p>{intro}</p>}</div>
    {children && <div className="actions">{children}</div>}
  </header>
}

export function Panel({ title, children, actions }: { title: string, children: ReactNode, actions?: ReactNode }) {
  return <section className="panel">
    <div className="panel-head"><h2>{title}</h2>{actions}</div>
    {children}
  </section>
}

export function Field({ label, hint, children }: { label: string, hint?: string, children: ReactNode }) {
  return <label className="field"><span>{label}</span>{children}{hint && <small>{hint}</small>}</label>
}

export function Notice({ error, success, loading }: { error?: string, success?: string, loading?: boolean }) {
  return <>
    {loading && <p className="notice" role="status">正在读取…</p>}
    {error && <p className="notice notice-error" role="alert">{error}</p>}
    {success && <p className="notice notice-success" role="status">{success}</p>}
  </>
}

export function Empty({ children }: { children: ReactNode }) {
  return <p className="empty">{children}</p>
}

const states: Record<string, string> = {
  pending: '等待中', queued: '排队中', waiting: '等待结果', waiting_results: '等待结果',
  running: '运行中', building: '构建中', evaluating: '评测中', syncing: '待同步',
  pending_sync: '待同步', awaiting_analysis: '待同步', analyzing: '分析中', analyzable: '可分析', complete: '已完成',
  completed: '已完成', finished: '已结束', succeeded: '已完成', archived: '已归档', scored: '已评分',
  failed: '执行异常', error: '执行异常', build_failed: '构建失败', canceled: '已取消',
  cancelled: '已取消', canceling: '正在取消', cancelling: '正在取消', missing: '无有效评分',
  adopt: '采用', retain: '保留', rollback: '回退', sealed: '已封存',
}

export const terminal = (state: string) => /^(analyzable|complete|completed|finished|succeeded|archived|failed|error|cancelled|canceled)$/.test(state)

export function Status({ state }: { state: string }) {
  return <span className="status" data-tone={/fail|error|missing|cancel/.test(state) ? 'warning' : terminal(state) || state === 'scored' ? 'done' : 'active'}>{states[state] ?? state}</span>
}

export function Timestamp({ value }: { value?: string }) {
  if (!value) return <span>—</span>
  const date = new Date(value)
  if (Number.isNaN(date.getTime())) return <span>{value}</span>
  return <time dateTime={value} title={value}>{date.toLocaleString('zh-CN', { dateStyle: 'short', timeStyle: 'medium' })}</time>
}

export function JsonBlock({ value }: { value: unknown }) {
  return <pre className="json-block">{typeof value === 'string' ? value : JSON.stringify(value, null, 2) ?? '—'}</pre>
}

export function Facts({ rows }: { rows: [string, ReactNode][] }) {
  return <dl className="facts">{rows.map(([key, value]) => <div key={key}><dt>{key}</dt><dd>{value ?? '—'}</dd></div>)}</dl>
}

export function Table({ columns, children }: { columns: string[], children: ReactNode }) {
  return <div className="table-scroll"><table><thead><tr>{columns.map(column => <th key={column} scope="col">{column}</th>)}</tr></thead><tbody>{children}</tbody></table></div>
}
