import { useState } from 'react'
import { params, projectPath, segment } from './api'
import { type Dataset, type DatasetItem, type DatasetSnapshot } from './catalog'
import { type Experiment } from './experiments'
import { canOperate, Empty, Facts, Field, Header, heading, input, JsonBlock, jsonField, Notice, PageButtons, Panel, route, Status, Table, Timestamp, useAction, useKeyset, useRemote, type PageProps } from './ui'

export interface Observation {
  observation_id: string
  parent_observation_id?: string
  kind: string
  name: string
  start_time?: string
  end_time?: string
  data?: unknown
}

export interface Trace {
  trace_id: string
  experiment_id?: string
  item_id?: string
  revision_id?: string
  name: string
  data?: unknown
  created_at?: string
  observations?: Observation[]
}

interface Score { score_id?: string, metric: string, value: number, verifier_ref: string }
interface Aggregate { value: number | null, valid: number, planned: number, missing: number }
interface Artifact { key: string, content_type: string, sha256: string, size: number }
interface ProjectedItem { item_id: string, revision_id: string, trace_id: string, scores: Record<string, Aggregate> }
interface Trial {
  trial_id: string
  retry_of?: string
  sample: number
  status: string
  trace_id: string
  scores?: Score[]
  artifacts?: Artifact[]
  observations?: Observation[]
  output?: unknown
  error?: string
}

interface TrialEvidence { item: ProjectedItem, trials: Trial[] | null }
interface Comparison {
  comparable: boolean
  items: { item_id: string, revision_id: string, candidate?: ProjectedItem, baseline?: ProjectedItem, deltas?: Record<string, number> }[]
}

const metricFormat = new Intl.NumberFormat('zh-CN', { maximumSignificantDigits: 9 })
const metricValue = (value: number | null | undefined) => value == null ? '缺失' : metricFormat.format(value)

export function Aggregates({ scores }: { scores?: Record<string, Aggregate> }) {
  const metrics = Object.entries(scores ?? {})
  return metrics.length ? <ul className="metrics">{metrics.map(([metric, score]) => <li key={metric} className="metric">
    <span>{metric}</span><strong>{metricValue(score.value)}</strong>
    <small>有效 {score.valid}/{score.planned}，缺失 {score.missing}</small>
  </li>)}</ul> : <span>—</span>
}

export function ComparePanel({ api, project, experiment }: Pick<PageProps, 'api' | 'project'> & { experiment: string }) {
  const path = `${projectPath(project)}/experiments`
  const experiments = useRemote<Experiment[]>(api, path)
  const [baseline, setBaseline] = useState('')
  const comparison = useRemote<Comparison>(api, baseline ? `${path}/${segment(experiment)}/compare${params({ baseline })}` : undefined)
  const options = experiments.value?.filter(candidate => candidate.id !== experiment)
  return <Panel title="对比基线">
    <form className="inline-form" onSubmit={event => setBaseline(input(heading(event), 'baseline'))}>
      <Field label="基线实验 ID"><input name="baseline" list="baselines" required />
        <datalist id="baselines">{options?.map(candidate => <option value={candidate.id} key={candidate.id} label={candidate.agent_ref} />)}</datalist>
      </Field>
      <button className="secondary" disabled={comparison.loading}>比较</button>
    </form>
    <Notice error={experiments.error || comparison.error} loading={experiments.loading || comparison.loading} />
    {!experiments.loading && !options?.length && <Empty>此项目暂无其他实验可供对比。</Empty>}
    {comparison.value && !comparison.loading && <>
      <p className={`notice${comparison.value.comparable ? ' notice-success' : ''}`}>
        {comparison.value.comparable ? '两轮实验的用例修订与评测条件一致。' : '两轮实验的评测条件不同。请检查模型、任务、修订和采样设置。'}
      </p>
      <Table columns={['用例', '实验评分', '基线评分', '差值']}>
        {(comparison.value.items ?? []).map(item => <tr key={`${item.item_id}:${item.revision_id}`}>
          <td><span className="identifier">{item.item_id}</span><br /><small className="identifier">{item.revision_id}</small></td>
          <td>{item.candidate && <a href={route(project, 'experiments', experiment, 'items', item.item_id)}>查看尝试</a>}<Aggregates scores={item.candidate?.scores} /></td>
          <td>{item.baseline && <a href={route(project, 'experiments', baseline, 'items', item.item_id)}>查看尝试</a>}<Aggregates scores={item.baseline?.scores} /></td>
          <td>{Object.entries(item.deltas ?? {}).map(([metric, value]) => <div key={metric}>{metric} {value > 0 ? '+' : ''}{metricValue(value)}</div>)}</td>
        </tr>)}
      </Table>
    </>}
  </Panel>
}

export function TrialEvidencePanel({ api, project, experiment, item, at, trialId }: Pick<PageProps, 'api' | 'project'> & { experiment: string, item: DatasetItem, at?: string, trialId?: string }) {
  const base = `${projectPath(project)}/experiments/${segment(experiment)}/items/${segment(item.id)}/evidence`
  const remote = useRemote<TrialEvidence>(api, base + params({ trial_id: trialId }))
  const frozen = useRemote<DatasetSnapshot>(api, at ? `${projectPath(project)}/datasets/${segment(item.dataset_id)}/items${params({ at, item_id: item.id })}` : undefined)
  const revision = frozen.value?.items?.find(record => record.revision_id === item.revision_id)
  const trials = remote.value?.trials ?? []
  return <Panel title={trialId ? '尝试详情' : '用例与尝试'} actions={<button className="subtle" type="button" onClick={remote.reload}>刷新证据</button>}>
    <div className="actions"><a href={route(project, 'experiments', experiment)}>所有实验项</a>
      {trialId && <a href={route(project, 'experiments', experiment, 'items', item.id)}>该用例的所有尝试</a>}
      {remote.value?.item.trace_id && <a href={route(project, 'traces', remote.value.item.trace_id)}>追踪与观测树</a>}
    </div>
    <Facts rows={[["用例 ID", <span className="identifier">{item.id}</span>], ["固定修订", <span className="identifier">{item.revision_id}</span>]]} />
    <details className="nested"><summary>该修订的输入与预期输出</summary><Notice {...frozen} /><div className="form-grid">
      <div><h3>输入</h3><JsonBlock value={revision ? revision.input : item.input} /></div><div><h3>预期输出</h3><JsonBlock value={revision ? revision.expected_output : item.expected_output} /></div>
    </div></details>
    <Notice {...remote} />
    {remote.value && <>
      <h3>汇总评分</h3><Aggregates scores={remote.value.item.scores} />
      {trials.length ? <div className="trial-stack">{trials.map(trial => <TrialRecord key={trial.trial_id}
        api={api} project={project} experiment={experiment} item={item.id} trial={trial} expanded={Boolean(trialId)} />)}</div>
        : <Empty>此实验项还没有可查询的尝试。</Empty>}
    </>}
  </Panel>
}

function TrialRecord({ api, project, experiment, item, trial, expanded }: Pick<PageProps, 'api' | 'project'> & { experiment: string, item: string, trial: Trial, expanded: boolean }) {
  const action = useAction()
  const trialRoute = (...parts: string[]) => route(project, 'experiments', experiment, 'items', item, ...parts)
  return <details className="trial" open={expanded || undefined}>
    <summary><span>采样 {trial.sample}</span> <Status state={trial.status} /><span className="identifier">{trial.trial_id}</span></summary>
    <div className="trial-content">
      <div className="actions">
        {!expanded && <a href={trialRoute(trial.trial_id)}>独立查看尝试</a>}
        {trial.retry_of && <a href={trialRoute(trial.retry_of)}>前一次尝试 {trial.retry_of}</a>}
      </div>
      <Notice error={trial.error} />
      {trial.scores?.length ? <Table columns={['指标', '评分', '验证器版本']}>{trial.scores.map((score, index) => <tr key={score.score_id ?? index}>
        <td>{score.metric}</td><td>{metricValue(score.value)}</td><td className="identifier">{score.verifier_ref}</td>
      </tr>)}</Table> : <Empty>此尝试没有有效评分。</Empty>}
      {trial.output !== undefined && <><h3>输出</h3><JsonBlock value={trial.output} /></>}
      {trial.observations?.length ? <><h3>尝试观测</h3><ObservationTree observations={trial.observations} /></> : null}
      {(trial.artifacts?.length ?? 0) > 0 && <>
        <h3>产物</h3><Table columns={['键', '类型', '大小（字节）', '操作']}>{trial.artifacts?.map(artifact => <tr key={artifact.key}>
          <td className="identifier" title={artifact.sha256}>{artifact.key}</td><td>{artifact.content_type}</td><td>{artifact.size}</td>
          <td><button type="button" className="subtle" disabled={action.pending} onClick={() => void action.perform(() => api.download(
            `${projectPath(project)}/trials/${segment(trial.trial_id)}/artifacts/${artifact.key.split('/').map(segment).join('/')}`, artifact.key,
          ))}>下载</button></td>
        </tr>)}</Table><Notice {...action} />
      </>}
    </div>
  </details>
}

export function TracesPage(props: PageProps) {
  return props.parts[0] ? <TraceDetail {...props} traceId={props.parts[0]} /> : <TraceList {...props} />
}

function TraceList({ api, project, role }: PageProps) {
  const path = `${projectPath(project)}/traces`
  const remote = useKeyset<Trace>(api, path, trace => trace.trace_id, 'cursor')
  const [capture, setCapture] = useState(false)
  const action = useAction()
  return <>
    <Header title="追踪" intro="查阅实验和生产运行的观测记录。">
      {canOperate(role) && <button type="button" onClick={() => setCapture(value => !value)}>{capture ? '关闭表单' : '导入生产追踪'}</button>}
    </Header>
    {capture && <Panel title="导入生产追踪">
      <form className="stack" onSubmit={event => {
        const fields = heading(event)
        void action.perform(async () => {
          const traceId = input(fields, 'trace_id')
          await api.send('POST', path, {
            trace_id: traceId,
            name: input(fields, 'name'),
            observations: jsonField(fields, 'observations', '观测记录'),
            data: jsonField(fields, 'data', '追踪数据', {}),
          })
          window.location.hash = route(project, 'traces', traceId)
        })
      }}>
        <div className="form-grid">
          <Field label="稳定追踪 ID"><input name="trace_id" required /></Field>
          <Field label="名称"><input name="name" required /></Field>
        </div>
        <Field label="观测记录（JSON 数组）" hint="至少包含一个根节点，填写 observation_id、kind、name，可用 parent_observation_id 关联父节点。">
          <textarea name="observations" rows={6} required />
        </Field>
        <Field label="追踪数据（JSON）"><textarea name="data" rows={3} /></Field>
        <Notice {...action} /><div><button disabled={action.pending}>导入追踪</button></div>
      </form>
    </Panel>}
    <Panel title="项目追踪">
      <Notice {...remote} />
      {remote.value?.length ? <Table columns={['名称', '追踪 ID', '来源', '创建时间']}>{remote.value.map(trace => <tr key={trace.trace_id}>
        <td><a href={route(project, 'traces', trace.trace_id)}>{trace.name}</a></td><td className="identifier">{trace.trace_id}</td>
        <td>{trace.experiment_id ? '实验' : '生产'}</td><td><Timestamp value={trace.created_at} /></td>
      </tr>)}</Table> : !remote.loading && !remote.error && <Empty>此项目尚无可查询的追踪。</Empty>}
      <PageButtons {...remote} />
    </Panel>
  </>
}

function TraceDetail({ api, project, role, traceId }: PageProps & { traceId: string }) {
  const prefix = projectPath(project)
  const remote = useRemote<Trace>(api, `${prefix}/traces/${segment(traceId)}`)
  const trace = remote.value
  const editing = Boolean(trace && !trace.experiment_id && canOperate(role))
  const datasets = useRemote<Dataset[]>(api, editing ? `${prefix}/datasets` : undefined)
  return <>
    <a className="back" href={route(project, 'traces')}>返回追踪</a>
    <Header title={trace?.name ?? '追踪详情'} intro={<span className="identifier">{traceId}</span>} />
    <Notice {...remote} />
    {trace && <div className="detail-grid trace-layout">
      <Panel title="观测树">
        {trace.observations?.length ? <ObservationTree observations={trace.observations} /> : <Empty>当前没有可查询的观测记录。</Empty>}
      </Panel>
      <Panel title="追踪详情">
        <Facts rows={[
          ['来源', trace.experiment_id ? <a href={route(project, 'experiments', trace.experiment_id, ...(trace.item_id ? ['items', trace.item_id] : []))}>实验执行</a> : '生产运行'],
          ['固定修订', trace.revision_id], ['创建时间', <Timestamp value={trace.created_at} />],
        ]} />
        {trace.data !== undefined && <JsonBlock value={trace.data} />}
        {editing && <>
          <h3>从追踪创建用例</h3>
          <form className="stack" onSubmit={event => {
            const fields = heading(event)
            const observation = input(fields, 'observation')
            window.location.hash = route(project, 'datasets', input(fields, 'dataset'), 'from-trace', traceId, ...(observation ? [observation] : []))
          }}>
            <Field label="目标数据集"><select name="dataset" required defaultValue="">
              <option value="">请选择数据集</option>{datasets.value?.map(dataset => <option key={dataset.id} value={dataset.id}>{dataset.name}</option>)}
            </select></Field>
            <Field label="来源观测"><select name="observation"><option value="">整条追踪</option>{trace.observations?.map(record => <option key={record.observation_id} value={record.observation_id}>{record.name}</option>)}</select></Field>
            <Notice {...datasets} /><button disabled={!datasets.value?.length}>添加到数据集</button>
          </form>
        </>}
      </Panel>
    </div>}
  </>
}

function ObservationTree({ observations }: { observations: Observation[] }) {
  const ids = new Set(observations.map(record => record.observation_id))
  const children = new Map<string, Observation[]>()
  const roots: Observation[] = []
  for (const record of observations) {
    const parent = record.parent_observation_id
    if (parent && ids.has(parent)) children.set(parent, [...(children.get(parent) ?? []), record])
    else roots.push(record)
  }
  return <ul className="obs-tree">{roots.map(record => <ObservationNode key={record.observation_id} record={record} children={children} />)}</ul>
}

function ObservationNode({ record, children }: { record: Observation, children: Map<string, Observation[]> }) {
  const nested = children.get(record.observation_id)
  return <li>
    <details>
      <summary><span>{record.name}</span> <span className="pill">{record.kind}</span></summary>
      <Facts rows={[["观测 ID", <span className="identifier">{record.observation_id}</span>], ["开始", <Timestamp value={record.start_time} />], ["结束", <Timestamp value={record.end_time} />]]} />
      {record.data !== undefined && <JsonBlock value={record.data} />}
    </details>
    {nested && <ul className="obs-tree">{nested.map(item => <ObservationNode key={item.observation_id} record={item} children={children} />)}</ul>}
  </li>
}
