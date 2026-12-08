import { useEffect, useMemo, useState } from 'react'
import { createRoot } from 'react-dom/client'
import { Api } from './api'
import { openSession, type Session } from './auth'
import { AccessPage, DatasetsPage, RegistryPage, type Project } from './catalog'
import { TracesPage } from './evidence'
import { ExperimentsPage } from './experiments'
import { AgentsPage, OptimizationsPage } from './rsi'
import { Empty, Field, Header, heading, input, messageOf, Notice, Panel, route, Timestamp, useAction, useRemote } from './ui'
import './style.css'

const modules = [
  { id: 'experiments', name: '实验', View: ExperimentsPage },
  { id: 'datasets', name: '数据集', View: DatasetsPage },
  { id: 'registry', name: '任务与验证器', View: RegistryPage },
  { id: 'agents', name: '代理与版本', View: AgentsPage },
  { id: 'traces', name: '追踪', View: TracesPage },
  { id: 'optimizations', name: '优化运行', View: OptimizationsPage, rsi: true },
  { id: 'access', name: '访问权限', View: AccessPage },
]

const roles: Record<string, string> = { read: '只读', operate: '操作', manage: '管理' }

function useHash() {
  const [hash, setHash] = useState(window.location.hash)
  useEffect(() => {
    const update = () => setHash(window.location.hash)
    window.addEventListener('hashchange', update)
    return () => window.removeEventListener('hashchange', update)
  }, [])
  try {
    return hash.replace(/^#\/?/, '').split('/').filter(Boolean).map(decodeURIComponent)
  } catch {
    return []
  }
}

function App() {
  const [session, setSession] = useState<Session>()
  const [initialError, setInitialError] = useState('')
  useEffect(() => {
    let stop: (() => void) | undefined
    let mounted = true
    openSession().then(session => {
      if (!mounted) return
      const { manager } = session
      const onLoad = manager.events.addUserLoaded(user => setSession({ ...session, user }))
      const onLogout = manager.events.addUserUnloaded(() => setSession({ ...session, user: null }))
      const onExpiry = manager.events.addAccessTokenExpired(() => setSession({ ...session, user: null }))
      stop = () => { onLoad(); onLogout(); onExpiry(); manager.stopSilentRenew() }
      setSession(session)
    }).catch(error => {
      if (mounted) setInitialError(messageOf(error))
    })
    return () => { mounted = false; stop?.() }
  }, [])
  if (!session?.user) return <SignIn session={session} error={initialError} />
  return <Workbench session={session} />
}

function Brand({ rsiEnabled }: { rsiEnabled: boolean }) {
  return <div className="brand">
    <span className="brand-mark" aria-hidden="true"><i /><i /><i /></span>
    <strong>{rsiEnabled ? 'Bootstrapping' : 'Touchstone'}</strong>
  </div>
}

function SignIn({ session, error }: { session?: Session, error?: string }) {
  const action = useAction()
  return <main className="login">
    <section className="login-frame">
      <div className="login-mark"><Brand rsiEnabled={session?.rsiEnabled ?? true} /></div>
      <div className="login-body">
        <h1>{session?.rsiEnabled ? '代理评测与优化' : '代理评测工作台'}</h1>
        <p>登录后查看你有权限访问的项目。</p>
        <Notice error={error || action.error} loading={!session && !error} />
        <div className="actions">
          {session && <button disabled={action.pending} onClick={() => void action.perform(() => session.manager.signinRedirect({ state: window.location.hash }))}>登录工作台</button>}
          {error && <button className="secondary" type="button" onClick={() => window.location.reload()}>重新连接</button>}
        </div>
      </div>
    </section>
  </main>
}

function Workbench({ session }: { session: Session }) {
  const token = session.user?.access_token ?? ''
  const api = useMemo(() => new Api(token), [token])
  const projects = useRemote<Project[]>(api, '/projects')
  const [newProject, setNewProject] = useState(false)
  const [projectId, moduleId, ...parts] = useHash()
  const project = projects.value?.find(candidate => candidate.id === projectId)
  const enabled = modules.filter(entry => !entry.rsi || session.rsiEnabled)
  const selected = enabled.find(entry => entry.id === moduleId) ?? enabled[0]
  const action = useAction()
  const role = project?.role ?? ''
  const user = session.user?.profile
  return <div className="workspace">
    <a className="skip" href="#main-content" onClick={event => { event.preventDefault(); document.getElementById('main-content')?.focus() }}>跳到主要内容</a>
    <aside className="rail">
      <a href="#/" className="brand-link" aria-label="返回项目列表"><Brand rsiEnabled={session.rsiEnabled} /></a>
      <div className="project-selector">
        <Field label="当前项目"><select value={project?.id ?? ''} onChange={event => {
          window.location.hash = event.target.value ? route(event.target.value, 'experiments') : '#/'
        }}>
          <option value="">选择项目</option>{projects.value?.map(project => <option value={project.id} key={project.id}>{project.name}</option>)}
        </select></Field>
      </div>
      <nav aria-label="工作台" className="rail-nav">
        <a className="nav-row" aria-current={!projectId ? 'page' : undefined} href="#/">项目</a>
        {project && <div className="nav-group">{enabled.map(entry => <a key={entry.id} className="nav-row" aria-current={selected.id === entry.id ? 'page' : undefined} href={route(project.id, entry.id)}>{entry.name}</a>)}</div>}
      </nav>
      <div className="account">
        <small title={user?.sub}>{user?.name ?? user?.preferred_username ?? user?.sub}</small>
        <button type="button" className="subtle" disabled={action.pending} onClick={() => void action.perform(() => session.manager.signoutRedirect())}>退出登录</button>
      </div>
    </aside>
    <main className="content" id="main-content" tabIndex={-1}>
      <div className="context-bar" aria-label="当前页面">
        <a href="#/">项目</a>{project && <><span aria-hidden="true">/</span><a href={route(project.id, 'experiments')}>{project.name}</a><span aria-hidden="true">/</span><span>{selected.name}</span><span className="role">{roles[role] ?? role}</span></>}
      </div>
      <Notice error={action.error} />
      {project ? <selected.View key={[project.id, selected.id, ...parts].join('/')} api={api} project={project.id} role={role} parts={parts} rsiEnabled={session.rsiEnabled} refreshProjects={projects.reload} /> : <>
        <Header title="项目" intro="使用项目划分用例、实验与执行证据的访问范围。">
          <button type="button" onClick={() => setNewProject(value => !value)}>{newProject ? '关闭表单' : '新建项目'}</button>
        </Header>
        {projectId && !projects.loading && !projects.error && <Notice error="该项目不存在或你没有访问权限。" />}
        {newProject && <NewProject api={api} done={project => {
          setNewProject(false)
          projects.setValue([...(projects.value ?? []), project])
          projects.reload()
          window.location.hash = route(project.id, 'experiments')
        }} />}
        <Panel title="可访问的项目" actions={<button type="button" className="subtle" onClick={projects.reload}>刷新</button>}>
          <Notice {...projects} />
          {projects.value?.length ? <ul className="project-list">{projects.value.map(project => <li key={project.id}>
            <a href={route(project.id, 'experiments')}>
              <strong>{project.name}</strong><span className="pill">{roles[project.role] ?? project.role}</span><span className="project-date"><Timestamp value={project.created_at} /></span>
            </a>
          </li>)}</ul> : !projects.loading && !projects.error && <Empty>当前没有可访问的项目。你可以新建项目，或由已有项目的管理员授权。</Empty>}
        </Panel>
      </>}
    </main>
  </div>
}

function NewProject({ api, done }: { api: Api, done: (project: Project) => void }) {
  const action = useAction()
  return <Panel title="新建项目">
    <form className="inline-form" onSubmit={event => {
      const fields = heading(event)
      void action.perform(async () => {
        const project = await api.send<Project>('POST', '/projects', { name: input(fields, 'name') })
        done(project)
      })
    }}>
      <Field label="项目名称"><input name="name" autoFocus required /></Field>
      <button disabled={action.pending}>创建项目</button>
    </form>
    <Notice {...action} />
  </Panel>
}

const root = document.getElementById('root')
if (root) createRoot(root).render(<App />)
