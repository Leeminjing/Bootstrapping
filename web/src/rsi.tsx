import { useMemo, useState } from 'react'
import { bytesAsBase64, params, projectPath, segment } from './api'
import { type Agent } from './catalog'
import { PlanFields, readSelectedPlan } from './experiments'
import { canOperate, Empty, Facts, Field, Header, heading, input, JsonBlock, jsonField, Notice, PageButtons, Panel, route, Status, Table, terminal, Timestamp, useAction, useKeyset, useRemote, useRunning, type PageProps } from './ui'

interface Page<T> { items: T[] | null, next_cursor?: string }
interface Version { version_id: string, parent_version_id?: string, digest: string, agent_id: string, agent_ref: string, image: string, command?: string[], created_at: string }
interface VersionList extends Page<Version> { current_version_id: string }
interface Decision { decision_id: string, run_id?: string, action: string, before_version_id: string, after_version_id: string, reason: string, experiment_ids?: string[], created_at: string }
interface Proposal { proposal_id: string, position: number, title: string, rationale: string, allowed_paths: string[], state: string, session_id: string, candidate_version_id?: string, error?: string }
interface ExperimentLink { experiment_id?: string, role: string, version_id: string, created_by_run: boolean }
interface Budget { proposals: number, cells: number, model_tokens: number, build_seconds: number }
interface Acceptance { metric: string, direction: string, minimum_improvement: number, minimum_coverage: number, critical_items?: Record<string, number> }
interface Optimization {
  run_id: string
  agent_id: string
  reference_version_id: string
  optimizer_ref: string
  state: string
  budget: Budget
  acceptance: Acceptance
  cells_used: number
  tokens_used: number
  proposals?: Proposal[]
  experiments?: ExperimentLink[]
  decision?: Decision
  created_at: string
  updated_at: string
}

interface Cell { cell_no: number, code: string, state: string, stdout?: string, stderr?: string, error?: string, checkpoint_ref?: string, recoverable: boolean, created_at: string }
interface Session { session_id: string, proposal_id: string, optimizer_ref: string, state: string, environment_id?: string, checkpoint_ref?: string, cells: Cell[] | null, next_cursor?: number }

export function AgentsPage(props: PageProps & { rsiEnabled: boolean }) {
  return props.parts[0] && props.rsiEnabled ? <AgentHistory {...props} agentId={props.parts[0]} /> : <AgentLibrary {...props} />
}

function AgentLibrary({ api, project, role, rsiEnabled }: PageProps & { rsiEnabled: boolean }) {
  const path = `${projectPath(project)}/agents`
  const agents = useKeyset<Agent>(api, path, agent => agent.ref)
  const [form, setForm] = useState<'register' | 'initial'>()
  const action = useAction()
  const [key] = useState(() => crypto.randomUUID())
  return <>
    <Header title="代理与版本" intro="登记可复跑的代理，查看基准版本与历史决策。">
      {canOperate(role) && <>
        <button type="button" className={rsiEnabled ? 'secondary' : ''} onClick={() => setForm(form === 'register' ? undefined : 'register')}>登记评测代理</button>
        {rsiEnabled && role === 'manage' && <button type="button" onClick={() => setForm(form === 'initial' ? undefined : 'initial')}>封存初始参考版本</button>}
      </>}
    </Header>
    {form && <Panel title={form === 'register' ? '登记评测代理' : '封存初始参考版本'}>
      <form className="stack" key={form} onSubmit={event => {
        const fields = heading(event)
        void action.perform(async () => {
          const agentId = input(fields, 'agent_id')
          const image = input(fields, 'image')
          const command = jsonField<string[]>(fields, 'command', '启动命令', [])
          if (form === 'register') {
            await api.send('POST', path, { agent_id: agentId, version: input(fields, 'version'), image, command })
            setForm(undefined)
            agents.reload()
          } else {
            const plainFiles = jsonField<Record<string, string>>(fields, 'files', 'Harness 文件')
            if (!plainFiles || typeof plainFiles !== 'object' || Array.isArray(plainFiles)) throw new Error('Harness 文件须为文件路径到文本内容的 JSON 对象。')
            const files = Object.fromEntries(Object.entries(plainFiles).map(([name, text]) => {
              if (typeof text !== 'string') throw new Error(`文件 ${name} 的内容须为字符串。`)
              return [name, bytesAsBase64(new TextEncoder().encode(text))]
            }))
            await api.send('POST', `${path}/${segment(agentId)}/versions`, { image, command, files, idempotency_key: key })
            window.location.hash = route(project, 'agents', agentId)
          }
        }, form === 'register' ? '代理已登记。' : '')
      }}>
        <div className="form-grid">
          <Field label="代理标识"><input name="agent_id" required /></Field>
          {form === 'register' && <Field label="固定版本标识"><input name="version" required /></Field>}
        </div>
        <Field label="OCI 镜像" hint="使用包含 sha256 摘要的镜像引用。"><input name="image" required /></Field>
        <Field label="启动命令（JSON 数组）"><textarea name="command" rows={2} required={form === 'initial'} /></Field>
        {form === 'initial' && <Field label="Harness 文件（路径到文件内容的 JSON 对象）"><textarea name="files" rows={7} required /></Field>}
        <Notice {...action} /><div className="actions"><button disabled={action.pending}>{form === 'register' ? '登记版本' : '封存版本'}</button>
          <button className="subtle" type="button" onClick={() => setForm(undefined)}>关闭表单</button></div>
      </form>
    </Panel>}
    <Panel title="可执行代理版本">
      <Notice loading={agents.loading} error={agents.error} success={!form ? action.success : undefined} />
      {agents.value?.length ? <Table columns={['代理', '固定引用', 'OCI 镜像']}>
        {agents.value.map(agent => <tr key={agent.ref}>
          <td>{rsiEnabled ? <a href={route(project, 'agents', agent.agent_id)}>{agent.agent_id}</a> : agent.agent_id}</td>
          <td className="identifier">{agent.ref}</td><td className="identifier">{agent.image}</td>
        </tr>)}
      </Table> : !agents.loading && !agents.error && <Empty>此项目尚无可执行代理版本。</Empty>}
      <PageButtons {...agents} />
    </Panel>
  </>
}

function AgentHistory({ api, project, role, agentId }: PageProps & { agentId: string }) {
  const path = `${projectPath(project)}/agents/${segment(agentId)}`
  const [cursor, setCursor] = useState('')
  const [decisionCursor, setDecisionCursor] = useState('')
  const versions = useRemote<VersionList>(api, `${path}/versions${params({ cursor })}`)
  const decisions = useRemote<Page<Decision>>(api, `${path}/version-decisions${params({ cursor: decisionCursor })}`)
  const [target, setTarget] = useState('')
  const [rollbackKey, setRollbackKey] = useState('')
  const action = useAction()
  const reference = versions.value?.current_version_id
  const allowRollback = role === 'manage'
  return <>
    <a className="back" href={route(project, 'agents')}>返回代理</a>
    <Header title={agentId} intro={reference ? <>当前参考版本 <span className="identifier">{reference}</span></> : '参考版本与决策历史'} />
    <Panel title="已封存版本" actions={<button type="button" className="subtle" onClick={versions.reload}>刷新</button>}>
      <Notice {...versions} />
      {versions.value?.items?.length ? <Table columns={['版本', '父版本', '内容摘要', '封存时间', '操作']}>
        {versions.value.items.map(version => <tr key={version.version_id}>
          <td className="identifier">{version.agent_ref}{version.version_id === reference && <p className="pill">当前参考</p>}</td>
          <td className="identifier">{version.parent_version_id ?? '—'}</td><td className="identifier">{version.digest}</td>
          <td><Timestamp value={version.created_at} /></td><td>{allowRollback && reference && version.version_id !== reference && <button type="button" className="subtle" onClick={() => {
            setTarget(version.version_id)
            setRollbackKey(crypto.randomUUID())
          }}>选择回退版本</button>}</td>
        </tr>)}
      </Table> : !versions.loading && !versions.error && <Empty>此代理尚无封存版本。</Empty>}
      <Pager cursor={cursor} next={versions.value?.next_cursor} change={setCursor} />
    </Panel>
    {target && reference && <Panel title="回退参考版本">
      <Facts rows={[["当前参考版本", <span className="identifier">{reference}</span>], ["回退到", <span className="identifier">{target}</span>]]} />
      <form className="stack" key={rollbackKey} onSubmit={event => {
        const fields = heading(event)
        if (!window.confirm('确认切换当前参考版本？')) return
        void action.perform(async () => {
          await api.send('POST', `${path}/rollback`, {
            expected_version_id: reference, target_version_id: target, reason: input(fields, 'reason'), idempotency_key: rollbackKey,
          })
          setTarget('')
          decisions.reload()
          versions.reload()
        }, '参考版本已回退。')
      }}>
        <Field label="回退理由"><textarea name="reason" required rows={3} /></Field>
        <Notice {...action} />
        <div className="actions"><button className="danger" disabled={action.pending}>回退到此版本</button><button className="subtle" type="button" onClick={() => setTarget('')}>关闭表单</button></div>
      </form>
    </Panel>}
    <Panel title="版本决策">
      <Notice {...decisions} success={!target ? action.success : undefined} />
      {decisions.value?.items?.length ? decisions.value.items.map(decision => <DecisionView key={decision.decision_id} decision={decision} project={project} />)
        : !decisions.loading && !decisions.error && <Empty>此代理尚无版本决策。</Empty>}
      <Pager cursor={decisionCursor} next={decisions.value?.next_cursor} change={setDecisionCursor} />
    </Panel>
  </>
}

function DecisionView({ decision, project }: { decision: Decision, project: string }) {
  return <article className="decision">
    <div className="actions"><Status state={decision.action} /><Timestamp value={decision.created_at} /></div>
    <p>{decision.reason}</p>
    <Facts rows={[["决策前", <span className="identifier">{decision.before_version_id}</span>], ["决策后", <span className="identifier">{decision.after_version_id}</span>]]} />
    <div className="actions">
      {decision.run_id && <a href={route(project, 'optimizations', decision.run_id)}>关联优化运行</a>}
      {decision.experiment_ids?.map(id => <a className="identifier" key={id} href={route(project, 'experiments', id)}>{id}</a>)}
    </div>
  </article>
}

function Pager<T extends string | number>({ cursor, next, change }: { cursor: T, next?: T, change: (cursor: T) => void }) {
  if (!cursor && !next) return null
  return <div className="pagination">
    {Boolean(cursor) && <button className="subtle" type="button" onClick={() => change((typeof cursor === 'number' ? 0 : '') as T)}>回到第一页</button>}
    {next ? <button type="button" className="secondary" onClick={() => change(next)}>下一页</button> : null}
  </div>
}

export function OptimizationsPage(props: PageProps) {
  const id = props.parts[0]
  return id && id !== 'new' ? <OptimizationDetail {...props} runId={id} /> : <OptimizationLibrary {...props} />
}

function OptimizationLibrary({ api, project, role, parts }: PageProps) {
  const path = `${projectPath(project)}/optimizations`
  const [cursor, setCursor] = useState('')
  const remote = useRemote<Page<Optimization>>(api, path + params({ cursor }))
  return <>
    <Header title="优化运行" intro="跟踪候选构建、固定条件评测和版本决策。">
      {canOperate(role) && <a className="button" href={route(project, 'optimizations', 'new')}>发起优化</a>}
    </Header>
    {parts[0] === 'new' && canOperate(role) && <OptimizationForm api={api} project={project} path={path} />}
    <Panel title="运行记录" actions={<button type="button" className="subtle" onClick={remote.reload}>刷新</button>}>
      <Notice {...remote} />
      {remote.value?.items?.length ? <Table columns={['运行 ID', '代理', '状态', '版本决策', '开始时间']}>
        {remote.value.items.map(run => <tr key={run.run_id}>
          <td><a className="identifier" href={route(project, 'optimizations', run.run_id)}>{run.run_id}</a></td>
          <td>{run.agent_id}</td><td><Status state={run.state} /></td><td>{run.decision ? <Status state={run.decision.action} /> : '—'}</td><td><Timestamp value={run.created_at} /></td>
        </tr>)}
      </Table> : !remote.loading && !remote.error && <Empty>此项目尚无优化运行。</Empty>}
      <Pager cursor={cursor} next={remote.value?.next_cursor} change={setCursor} />
    </Panel>
  </>
}

function OptimizationForm({ api, project, path }: Pick<PageProps, 'api' | 'project'> & { path: string }) {
  const agents = useRemote<Agent[]>(api, `${projectPath(project)}/agents`)
  const agentIds = useMemo(() => Array.from(new Set(agents.value?.map(value => value.agent_id) ?? [])), [agents.value])
  const [key] = useState(() => crypto.randomUUID())
  const action = useAction()
  return <Panel title="发起优化运行">
    <form className="stack" onSubmit={event => {
      const fields = heading(event)
      void action.perform(async () => {
        const run = await api.send<Optimization>('POST', path, {
          agent_id: input(fields, 'agent_id'), optimizer_ref: input(fields, 'optimizer_ref'), experiment: readSelectedPlan(fields),
          budget: {
            proposals: Number(fields.get('proposals')), cells: Number(fields.get('cells')),
            model_tokens: Number(fields.get('model_tokens')), build_seconds: Number(fields.get('build_seconds')),
          },
          acceptance: {
            metric: input(fields, 'metric'), direction: input(fields, 'direction'), minimum_improvement: Number(fields.get('minimum_improvement')),
            minimum_coverage: Number(fields.get('minimum_coverage')), critical_items: jsonField(fields, 'critical_items', '关键用例阈值', {}),
          },
          idempotency_key: key,
        })
        window.location.hash = route(project, 'optimizations', run.run_id)
      })
    }}>
      <div className="form-grid">
        <Field label="优化对象" hint="选择已有参考版本的代理。"><input name="agent_id" list="optimization-agents" required />
          <datalist id="optimization-agents">{agentIds.map(id => <option key={id}>{id}</option>)}</datalist>
        </Field>
        <Field label="优化者模型版本" hint="可信模型网关中固定的优化者模型标识。"><input name="optimizer_ref" required /></Field>
      </div>
      <Notice error={agents.error} />
      <fieldset className="stack"><legend>固定评测条件</legend><PlanFields api={api} project={project} /></fieldset>
      <fieldset className="stack"><legend>构建预算</legend><div className="form-grid form-grid-numbers">
        <Field label="提案数"><input name="proposals" type="number" min={1} defaultValue={1} required /></Field>
        <Field label="执行单元数"><input name="cells" type="number" min={1} defaultValue={10} required /></Field>
        <Field label="模型 Token 数"><input name="model_tokens" type="number" min={1} defaultValue={10000} required /></Field>
        <Field label="构建时限（秒）"><input name="build_seconds" type="number" min={1} defaultValue={300} required /></Field>
      </div></fieldset>
      <fieldset className="stack"><legend>采纳门槛</legend>
        <div className="form-grid form-grid-numbers">
          <Field label="主指标名称"><input name="metric" required /></Field>
          <Field label="改进方向"><select name="direction"><option value="maximize">分数越高越好</option><option value="minimize">分数越低越好</option></select></Field>
          <Field label="最小提升"><input name="minimum_improvement" type="number" min={0} step="any" required /></Field>
          <Field label="最低评分覆盖率" hint="填写 0 到 1 之间的比例。"><input name="minimum_coverage" type="number" min={0} max={1} step="any" defaultValue={1} required /></Field>
        </div>
        <Field label="关键用例阈值（用例 ID 到分数的 JSON 对象）"><textarea name="critical_items" rows={3} defaultValue="{}" /></Field>
      </fieldset>
      <Notice {...action} /><div className="actions"><button disabled={action.pending}>开始优化</button><a href={route(project, 'optimizations')}>关闭表单</a></div>
    </form>
  </Panel>
}

function OptimizationDetail({ api, project, role, parts, runId }: PageProps & { runId: string }) {
  const path = `${projectPath(project)}/optimizations/${segment(runId)}`
  const remote = useRunning<Optimization>(api, path, run => !terminal(run.state))
  const run = remote.value
  const action = useAction()
  const session = parts[1] === 'sessions' ? parts[2] : undefined
  return <>
    <a className="back" href={route(project, 'optimizations')}>返回优化运行</a>
    <Header title="优化运行详情" intro={<span className="identifier">{runId}</span>}>
      {run && <Status state={run.state} />}
      {run && canOperate(role) && !terminal(run.state) && !run.state.includes('cancel') && <button className="danger" type="button" disabled={action.pending} onClick={() => {
        if (window.confirm('取消这轮优化？')) void action.perform(async () => {
          await api.send('POST', `${path}/cancel`)
          remote.reload()
        }, '已请求取消优化。')
      }}>取消优化</button>}
    </Header>
    <Notice {...remote} /><Notice {...action} />
    {run && <>
      <Panel title="运行与采纳条件" actions={remote.connection && <span className="live" data-connected={remote.connection === 'live'}>{remote.connection === 'live' ? '实时更新' : remote.connection === 'paused' ? '实时更新已停止' : '正在连接进度流'}</span>}>
        <Facts rows={[
          ['代理', <a href={route(project, 'agents', run.agent_id)}>{run.agent_id}</a>], ['固定参考版本', <span className="identifier">{run.reference_version_id}</span>],
          ['优化者模型版本', run.optimizer_ref], ['执行单元', `${run.cells_used} / ${run.budget.cells}`], ['模型 Token', `${run.tokens_used} / ${run.budget.model_tokens}`],
          ['构建时限（秒）', run.budget.build_seconds], ['主指标', run.acceptance.metric], ['最低覆盖率', `${run.acceptance.minimum_coverage * 100}%`],
          ['最小提升', run.acceptance.minimum_improvement], ['方向', run.acceptance.direction === 'minimize' ? '分数越低越好' : '分数越高越好'],
          ['更新时间', <Timestamp value={run.updated_at} />],
        ]} />
        {run.acceptance.critical_items && <details className="nested"><summary>关键用例阈值</summary><JsonBlock value={run.acceptance.critical_items} /></details>}
      </Panel>
      {session && <SessionPanel api={api} project={project} sessionId={session} runId={runId} cellNumber={parts[3]} />}
      <div className="detail-grid">
        <Panel title="改进提案">
          {run.proposals?.length ? run.proposals.map(proposal => <article key={proposal.proposal_id} className="proposal">
            <div className="proposal-title"><h3>{proposal.title}</h3><Status state={proposal.state} /></div>
            <p>{proposal.rationale}</p>
            <Facts rows={[["候选版本", proposal.candidate_version_id], ["允许修改", proposal.allowed_paths?.join(', ')]]} />
            {proposal.error && <Notice error={proposal.error} />}
            {proposal.session_id && <a href={route(project, 'optimizations', runId, 'sessions', proposal.session_id)}>查看优化会话</a>}
          </article>) : <Empty>本轮还没有改进提案。</Empty>}
        </Panel>
        <Panel title="关联实验">
          {run.experiments?.length ? <Table columns={['角色', '代理版本', '实验']}>
            {run.experiments.map(record => <tr key={`${record.role}:${record.version_id}`}>
              <td>{record.role === 'baseline' ? record.created_by_run ? '基线' : '复用基线' : '候选'}</td>
              <td className="identifier">{record.version_id}</td>
              <td>{record.experiment_id ? <a className="identifier" href={route(project, 'experiments', record.experiment_id)}>{record.experiment_id}</a> : '等待实验'}</td>
            </tr>)}
          </Table> : <Empty>本轮还没有关联实验。</Empty>}
        </Panel>
      </div>
      <Panel title="版本决策">{run.decision ? <DecisionView decision={run.decision} project={project} /> : <Empty>评测和归档完成后将显示决策依据。</Empty>}</Panel>
    </>}
  </>
}

function SessionPanel({ api, project, sessionId, runId, cellNumber }: Pick<PageProps, 'api' | 'project'> & { sessionId: string, runId: string, cellNumber?: string }) {
  const [cursor, setCursor] = useState(0)
  const path = `${projectPath(project)}/optimization-sessions/${segment(sessionId)}`
  const remote = useRemote<Session>(api, path + params({ cursor: cursor || undefined }))
  const cell = useRemote<Cell>(api, cellNumber ? `${path}/cells/${segment(cellNumber)}` : undefined)
  return <Panel title="优化会话" actions={<button type="button" className="subtle" onClick={remote.reload}>刷新会话</button>}>
    <div className="actions"><a href={route(project, 'optimizations', runId)}>返回运行</a>{cellNumber && <a href={route(project, 'optimizations', runId, 'sessions', sessionId)}>返回执行单元列表</a>}</div>
    <Notice {...remote} /><Notice error={cell.error} loading={Boolean(cellNumber) && cell.loading} />
    {remote.value && <Facts rows={[
      ['会话 ID', <span className="identifier">{remote.value.session_id}</span>], ['沙箱 ID', <span className="identifier">{remote.value.environment_id}</span>],
      ['状态', <Status state={remote.value.state} />], ['工作区检查点', <span className="identifier">{remote.value.checkpoint_ref}</span>],
    ]} />}
    {cellNumber ? cell.value && <CellDetails cell={cell.value} /> : <>
      {remote.value?.cells?.length ? <Table columns={['执行单元', '状态', '时间', '诊断']}>
        {remote.value.cells.map(record => <tr key={record.cell_no}>
          <td><a href={route(project, 'optimizations', runId, 'sessions', sessionId, String(record.cell_no))}>Cell {record.cell_no}</a></td>
          <td><Status state={record.state} /></td><td><Timestamp value={record.created_at} /></td><td>{record.error ?? '—'}</td>
        </tr>)}
      </Table> : remote.value && <Empty>此会话尚无执行单元。</Empty>}
      <Pager cursor={cursor} next={remote.value?.next_cursor} change={setCursor} />
    </>}
  </Panel>
}

function CellDetails({ cell }: { cell: Cell }) {
  return <article>
    <div className="actions"><h3>Cell {cell.cell_no}</h3><Status state={cell.state} /></div>
    <Facts rows={[["执行时间", <Timestamp value={cell.created_at} />], ["检查点", cell.checkpoint_ref], ["错误可恢复", cell.recoverable ? '是' : '否']]} />
    <Notice error={cell.error} />
    <h3>代码</h3><JsonBlock value={cell.code} />
    {cell.stdout && <><h3>标准输出</h3><JsonBlock value={cell.stdout} /></>}
    {cell.stderr && <><h3>标准错误</h3><JsonBlock value={cell.stderr} /></>}
  </article>
}
