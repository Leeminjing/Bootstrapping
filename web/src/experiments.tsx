import { useState } from 'react'
import { params, projectPath, segment } from './api'
import { type Agent, type Dataset, type DatasetItem, type DatasetSnapshot } from './catalog'
import { TrialEvidencePanel, Aggregates, ComparePanel } from './evidence'
import { canOperate, Empty, Facts, Field, Header, heading, input, JsonBlock, jsonField, Notice, PageButtons, Panel, route, Status, Table, terminal, Timestamp, useAction, useKeyset, useRemote, useRunning, type PageProps } from './ui'

export interface PlanInput {
  dataset_id: string
  at?: string
  item_ids?: string[]
  model: string
  model_options: Record<string, unknown>
  samples: number
  concurrency: number
  max_retries: number
  timeout_seconds: number
}

interface FrozenPlan extends PlanInput { fingerprint: string, items: (DatasetItem & { verifier?: { ref: string } })[] }
export interface Experiment {
  id: string
  project_id: string
  job_id: string
  agent_ref: string
  state: string
  plan: FrozenPlan
  created_at: string
  updated_at: string
  analysis_ready: boolean
  completed_samples: number
  total_samples: number
}

export function readPlan(fields: FormData): PlanInput {
  return {
    dataset_id: input(fields, 'dataset_id'),
    at: input(fields, 'at') || undefined,
    item_ids: fields.getAll('item_ids').map(String),
    model: input(fields, 'model'),
    model_options: jsonField(fields, 'model_options', '模型参数', {}),
    samples: Number(fields.get('samples')),
    concurrency: Number(fields.get('concurrency')),
    max_retries: Number(fields.get('max_retries')),
    timeout_seconds: Number(fields.get('timeout_seconds')),
  }
}

export function PlanFields({ api, project }: Pick<PageProps, 'api' | 'project'>) {
  const prefix = projectPath(project)
  const datasets = useRemote<Dataset[]>(api, `${prefix}/datasets`)
  const [dataset, setDataset] = useState('')
  const [at, setAt] = useState('')
  const [subset, setSubset] = useState(false)
  const cases = useRemote<DatasetSnapshot>(api, dataset ? `${prefix}/datasets/${segment(dataset)}/items${params({ at })}` : undefined)
  return <>
    <div className="form-grid">
      <Field label="数据集"><input name="dataset_id" list="plan-datasets" value={dataset} required onChange={event => setDataset(event.target.value)} />
        <datalist id="plan-datasets">{datasets.value?.map(option => <option key={option.id} value={option.id} label={option.name} />)}</datalist>
      </Field>
      <Field label="用例版本时间点" hint="可选 ISO 8601 时间，默认固定当前用例修订。"><input name="at" onBlur={event => setAt(event.target.value.trim())} /></Field>
    </div>
    <Notice error={datasets.error} />
    {dataset && <>
      <label className="checkbox"><input type="checkbox" checked={subset} onChange={event => setSubset(event.target.checked)} />选择部分用例</label>
      {subset && <fieldset className="selection" key={`${dataset}:${at}`}>
        <legend>要运行的用例</legend>
        <Notice {...cases} />
        {!cases.loading && cases.value?.items?.map(item => <label key={item.id} className="checkbox">
          <input type="checkbox" name="item_ids" value={item.id} /><span className="identifier">{item.id}</span>
        </label>)}
        {!cases.loading && !cases.value?.items?.length && <Empty>没有可选择的用例。</Empty>}
      </fieldset>}
    </>}
    <input type="hidden" name="partial_selection" value={subset ? 'yes' : ''} />
    <div className="form-grid">
      <Field label="被测模型" hint="输入可信模型网关中的固定模型标识。"><input name="model" required /></Field>
      <Field label="模型参数（JSON 对象）"><textarea name="model_options" rows={2} defaultValue="{}" /></Field>
    </div>
    <div className="form-grid form-grid-numbers">
      <Field label="每个用例采样数"><input type="number" name="samples" defaultValue={1} min={1} required /></Field>
      <Field label="并发上限"><input type="number" name="concurrency" defaultValue={1} min={1} required /></Field>
      <Field label="每个采样重试数"><input type="number" name="max_retries" defaultValue={0} min={0} required /></Field>
      <Field label="每次尝试超时（秒）"><input type="number" name="timeout_seconds" defaultValue={300} min={1} required /></Field>
    </div>
  </>
}

export function readSelectedPlan(fields: FormData) {
  const plan = readPlan(fields)
  if (input(fields, 'partial_selection') && !plan.item_ids?.length) throw new Error('请至少选择一个用例。')
  return plan
}

export function ExperimentsPage(props: PageProps) {
  return props.parts[0] && props.parts[0] !== 'new' ? <ExperimentDetail {...props} experimentId={props.parts[0]} /> : <ExperimentLibrary {...props} />
}

function ExperimentLibrary({ api, project, role, parts }: PageProps) {
  const path = `${projectPath(project)}/experiments`
  const remote = useKeyset<Experiment>(api, path, experiment => experiment.id)
  const writing = canOperate(role)
  return <>
    <Header title="实验" intro="提交固定配置，追踪每个采样的执行证据。">
      {writing && <a className="button" href={route(project, 'experiments', 'new')}>提交实验</a>}
    </Header>
    {writing && parts[0] === 'new' && <ExperimentForm api={api} project={project} path={path} />}
    <Panel title="实验记录" actions={<button type="button" className="subtle" onClick={remote.reload}>刷新</button>}>
      <Notice {...remote} />
      {remote.value?.length ? <Table columns={['实验', '固定代理版本', '状态', '提交时间']}>
        {remote.value.map(experiment => <tr key={experiment.id}>
          <td><a className="identifier" href={route(project, 'experiments', experiment.id)}>{experiment.id}</a></td>
          <td className="identifier">{experiment.agent_ref}</td><td><Status state={experiment.state} /></td><td><Timestamp value={experiment.created_at} /></td>
        </tr>)}
      </Table> : !remote.loading && !remote.error && <Empty>此项目尚无实验。</Empty>}
      <PageButtons {...remote} />
    </Panel>
  </>
}

function ExperimentForm({ api, project, path }: Pick<PageProps, 'api' | 'project'> & { path: string }) {
  const agents = useRemote<Agent[]>(api, `${projectPath(project)}/agents`)
  const action = useAction()
  const [key] = useState(() => crypto.randomUUID())
  return <Panel title="提交独立实验">
    <form className="stack" onSubmit={event => {
      const fields = heading(event)
      void action.perform(async () => {
        const experiment = await api.send<Experiment>('POST', path, {
          ...readSelectedPlan(fields), agent_ref: input(fields, 'agent_ref'), idempotency_key: key,
        })
        window.location.hash = route(project, 'experiments', experiment.id)
      })
    }}>
      <Field label="固定代理版本"><input name="agent_ref" list="agent-options" required placeholder="agent@version" />
        <datalist id="agent-options">{agents.value?.map(agent => <option key={agent.ref} value={agent.ref} />)}</datalist>
      </Field>
      <Notice error={agents.error} />
      <PlanFields api={api} project={project} />
      <Notice {...action} />
      <div className="actions"><button disabled={action.pending}>创建实验</button><a href={route(project, 'experiments')}>关闭表单</a></div>
    </form>
  </Panel>
}

function ExperimentDetail({ api, role, project, parts, experimentId }: PageProps & { experimentId: string }) {
  const path = `${projectPath(project)}/experiments/${segment(experimentId)}`
  const remote = useRunning<Experiment>(api, path, experiment => !terminal(experiment.state) || experiment.state === 'cancelled' && !experiment.analysis_ready)
  const action = useAction()
  const experiment = remote.value
  const view = parts[1]
  const item = experiment?.plan.items.find(item => item.id === parts[2])
  return <>
    <a className="back" href={route(project, 'experiments')}>返回实验</a>
    <Header title="实验详情" intro={<span className="identifier">{experimentId}</span>}>
      {experiment && <Status state={experiment.state} />}
      {canOperate(role) && experiment && !terminal(experiment.state) && !/sync|cancel|analysis/.test(experiment.state) && <button className="danger" type="button" disabled={action.pending} onClick={() => {
        if (window.confirm('取消这轮实验？当前已归档的执行证据仍可查询。')) void action.perform(async () => {
          await api.send('POST', `${path}/cancel`)
          remote.reload()
        }, '已请求取消实验。')
      }}>取消实验</button>}
    </Header>
    <Notice {...remote} /><Notice {...action} />
    {experiment && <>
      <nav className="tabs" aria-label="实验视图">
        <a aria-current={view !== 'compare' ? 'page' : undefined} href={route(project, 'experiments', experimentId)}>执行与证据</a>
        <a aria-current={view === 'compare' ? 'page' : undefined} href={route(project, 'experiments', experimentId, 'compare')}>基线对比</a>
      </nav>
      {view === 'compare' ? <ComparePanel api={api} project={project} experiment={experimentId} /> : <>
        <Panel title="执行配置" actions={remote.connection && <span className="live" data-connected={remote.connection === 'live'}>{remote.connection === 'live' ? '实时更新' : remote.connection === 'paused' ? '实时更新已停止' : '正在连接进度流'}</span>}>
          <Facts rows={[
            ['固定代理版本', <span className="identifier">{experiment.agent_ref}</span>], ['被测模型', experiment.plan.model],
            ['用例快照', <a href={route(project, 'datasets', experiment.plan.dataset_id, 'at', experiment.plan.at ?? '')}><Timestamp value={experiment.plan.at} /></a>],
            ['作业 ID', <span className="identifier">{experiment.job_id}</span>], ['每个用例采样数', experiment.plan.samples],
            ['并发上限', experiment.plan.concurrency], ['每个采样重试数', experiment.plan.max_retries],
            ['尝试超时（秒）', experiment.plan.timeout_seconds], ['更新时间', <Timestamp value={experiment.updated_at} />],
          ]} />
          {experiment.total_samples > 0 && <div className="sample-progress">
            <span>已结算采样 {experiment.completed_samples} / {experiment.total_samples}</span>
            <progress aria-label="已结算采样" value={experiment.completed_samples} max={experiment.total_samples} />
          </div>}
          <details className="nested"><summary>模型参数和计划摘要</summary><JsonBlock value={experiment.plan.model_options ?? {}} /><p className="identifier">{experiment.plan.fingerprint}</p></details>
        </Panel>
        {item ? <TrialEvidencePanel api={api} project={project} experiment={experimentId} item={item} at={experiment.plan.at} trialId={parts[3]} /> : <Panel title="实验项">
          <ExperimentItems api={api} project={project} experiment={experiment} />
        </Panel>}
      </>}
    </>}
  </>
}

interface ArchivedScores {
  items?: Record<string, Record<string, { value: number | null, valid: number, expected: number, missing: number }>>
}

function ExperimentItems({ api, project, experiment }: Pick<PageProps, 'api' | 'project'> & { experiment: Experiment }) {
  const archived = useRemote<ArchivedScores>(api, terminal(experiment.state) || /sync|awaiting_analysis/.test(experiment.state)
    ? `${projectPath(project)}/experiments/${segment(experiment.id)}/archived` : undefined)
  return <><Notice {...archived} /><Table columns={['用例', '固定修订', '固定任务 / 验证器', '正式评分']}>
    {experiment.plan.items.map(item => <tr key={item.id}>
      <td><a className="identifier" href={route(project, 'experiments', experiment.id, 'items', item.id)}>{item.id}</a></td>
      <td className="identifier">{item.revision_id}</td><td className="identifier">{item.task_ref}<br />{item.verifier?.ref}</td>
      <td><Aggregates scores={Object.fromEntries(Object.entries(archived.value?.items?.[item.id] ?? {}).map(([metric, result]) => [metric, { ...result, planned: result.expected }]))} /></td>
    </tr>)}
  </Table></>
}
