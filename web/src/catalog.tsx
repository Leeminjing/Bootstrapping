import { useState, type ReactNode } from 'react'
import { params, projectPath, segment } from './api'
import { ImageBuild } from './images'
import { canOperate, Empty, Facts, Field, Header, heading, input, JsonBlock, jsonField, Notice, PageButtons, Panel, route, Table, Timestamp, useAction, useKeyset, useRemote, type PageProps } from './ui'

export interface Project { id: string, name: string, role: string, created_at: string }
export interface Dataset { id: string, name: string, input_schema?: unknown, output_schema?: unknown, created_at: string }
export interface Task { ref: string, image?: string, instruction?: string, verifier_ref: string, command?: string[], initial_files?: Record<string, string> }
export interface Verifier { ref: string, image?: string, command?: string[], private: boolean, metrics?: { name: string }[], artifacts?: string[] }
export interface Agent { agent_id: string, version: string, ref: string, image: string, command?: string[] }
interface Source { trace_id: string, observation_id?: string }
export interface DatasetItem {
  id: string
  dataset_id: string
  revision_id: string
  task_ref: string
  input: unknown
  expected_output: unknown
  metadata?: Record<string, unknown>
  source?: Source
  valid_from: string
}

export interface DatasetSnapshot { dataset: Dataset, at: string, items: DatasetItem[] | null }

const roles: Record<string, string> = { read: '只读', operate: '操作', manage: '管理' }

export function AccessPage({ api, project, role, refreshProjects }: PageProps) {
  const accessPath = `${projectPath(project)}/access`
  const remote = useRemote<{ subject: string, role: string }[]>(api, role === 'manage' ? accessPath : undefined)
  const action = useAction()
  return <>
    <Header title="项目访问权限" />
    {role !== 'manage' ? <Empty>你在此项目中的权限为{roles[role] ?? role}。项目管理员可以查看和更新访问权限。</Empty> : <div className="detail-grid">
      <Panel title="项目成员">
        <Notice {...remote} />
        {remote.value?.length ? <Table columns={['账号标识', '权限']}>{remote.value.map(member => <tr key={member.subject}>
          <td className="identifier">{member.subject}</td><td>{roles[member.role] ?? member.role}</td>
        </tr>)}</Table> : remote.value && <Empty>当前没有成员记录。</Empty>}
      </Panel>
      <Panel title="更新成员权限">
        <form className="stack" onSubmit={event => {
          const fields = heading(event)
          void action.perform(async () => {
            await api.send('PUT', accessPath, { subject: input(fields, 'subject'), role: input(fields, 'role') })
            refreshProjects?.()
            remote.reload()
          }, '权限已更新。')
        }}>
          <Field label="OIDC 账号标识"><input name="subject" required /></Field>
          <Field label="项目权限"><select name="role" defaultValue="read">
            <option value="read">只读</option><option value="operate">操作</option><option value="manage">管理</option><option value="">撤销访问</option>
          </select></Field>
          <Notice {...action} /><div><button disabled={action.pending}>更新权限</button></div>
        </form>
      </Panel>
    </div>}
  </>
}

export function DatasetsPage(props: PageProps) {
  return props.parts[0] ? <DatasetDetail {...props} dataset={props.parts[0]} /> : <DatasetLibrary {...props} />
}

function DatasetLibrary({ api, project, role }: PageProps) {
  const path = `${projectPath(project)}/datasets`
  const remote = useKeyset<Dataset>(api, path, item => item.id)
  const action = useAction()
  const [creating, setCreating] = useState(false)
  return <>
    <Header title="数据集" intro="维护实验用例与固定修订。">
      {canOperate(role) && <button type="button" onClick={() => setCreating(value => !value)}>{creating ? '关闭表单' : '新建数据集'}</button>}
    </Header>
    {creating && <Panel title="新建数据集">
      <form className="stack" onSubmit={event => {
        const fields = heading(event)
        void action.perform(async () => {
          const dataset = await api.send<Dataset>('POST', path, {
            name: input(fields, 'name'),
            input_schema: jsonField(fields, 'input_schema', '输入约束', {}),
            output_schema: jsonField(fields, 'output_schema', '预期输出约束', {}),
          })
          window.location.hash = route(project, 'datasets', dataset.id)
        })
      }}>
        <Field label="名称"><input name="name" autoFocus required /></Field>
        <div className="form-grid">
          <Field label="输入约束" hint="可选 JSON Schema"><textarea name="input_schema" rows={4} /></Field>
          <Field label="预期输出约束" hint="可选 JSON Schema"><textarea name="output_schema" rows={4} /></Field>
        </div>
        <Notice {...action} /><div><button disabled={action.pending}>创建数据集</button></div>
      </form>
    </Panel>}
    <Panel title="项目数据集">
      <Notice {...remote} />
      {remote.value?.length ? <Table columns={['名称', '标识', '创建时间']}>{remote.value.map(dataset => <tr key={dataset.id}>
        <td><a href={route(project, 'datasets', dataset.id)}>{dataset.name}</a></td>
        <td className="identifier">{dataset.id}</td><td><Timestamp value={dataset.created_at} /></td>
      </tr>)}</Table> : remote.value && <Empty>此项目尚无数据集。</Empty>}
      <PageButtons {...remote} />
    </Panel>
  </>
}

function DatasetDetail({ api, project, role, dataset, parts }: PageProps & { dataset: string }) {
  const writable = canOperate(role)
  const prefix = projectPath(project)
  const path = `${prefix}/datasets/${segment(dataset)}/items`
  const [asOf, setAsOf] = useState(parts[1] === 'at' ? parts[2] ?? '' : '')
  const [draft, setDraft] = useState<'new' | DatasetItem>()
  const source = parts[1] === 'from-trace' ? { trace_id: parts[2], observation_id: parts[3] } : undefined
  const remote = useRemote<DatasetSnapshot>(api, path + params({ at: asOf }))
  const tasks = useRemote<Task[]>(api, writable ? `${prefix}/tasks` : undefined)
  const action = useAction()
  const editing = writable && !asOf && (draft !== undefined || source?.trace_id)
  const current = remote.value?.dataset
  return <>
    <a className="back" href={route(project, 'datasets')}>返回数据集</a>
    <Header title={current?.name ?? '数据集'} intro={current?.id}>
      {writable && !asOf && <button type="button" onClick={() => setDraft('new')}>新建用例</button>}
    </Header>
    <Panel title="用例版本">
      <form className="inline-form" onSubmit={event => {
        const fields = heading(event)
        setDraft(undefined)
        setAsOf(input(fields, 'at'))
      }}>
        <Field label="版本时间点" hint="输入 ISO 8601 时间，例如 2026-12-08T10:00:00Z"><input name="at" defaultValue={asOf} placeholder="当前版本" required /></Field>
        <button className="secondary">读取历史版本</button>
        {asOf && <button type="button" className="subtle" onClick={() => setAsOf('')}>返回当前版本</button>}
      </form>
      {asOf && <p className="notice">正在查看 <Timestamp value={asOf} /> 的用例快照。</p>}
      {current && <details className="nested"><summary>用例结构约束</summary>
        <div className="form-grid"><div><h3>输入</h3><JsonBlock value={current.input_schema} /></div><div><h3>预期输出</h3><JsonBlock value={current.output_schema} /></div></div>
      </details>}
      <Notice {...remote} />
      {remote.value?.items?.length ? <Table columns={['用例', '固定任务', '当前读取的修订', '操作']}>
        {remote.value.items.map(item => <tr key={item.id}>
          <td><details className="item-inline"><summary className="identifier">{item.id}</summary>
            <div className="inline-data"><h3>输入</h3><JsonBlock value={item.input} /><h3>预期输出</h3><JsonBlock value={item.expected_output} />
              <h3>元数据</h3><JsonBlock value={item.metadata} />
              {item.source && <p>来源 <a href={route(project, 'traces', item.source.trace_id)}>{item.source.observation_id ?? item.source.trace_id}</a></p>}
            </div>
          </details></td><td className="identifier">{item.task_ref}</td>
          <td><span className="identifier">{item.revision_id}</span><br /><Timestamp value={item.valid_from} /></td>
          <td>{writable && !asOf ? <button type="button" className="subtle" onClick={() => setDraft(item)}>编辑修订</button> : '只读'}</td>
        </tr>)}
      </Table> : remote.value && !remote.loading && <Empty>该时间点的数据集中没有用例。</Empty>}
    </Panel>
    {editing && <ItemEditor key={draft && draft !== 'new' ? draft.id : 'new'} tasks={tasks.value ?? []}
      item={draft === 'new' ? undefined : draft} source={source} action={action} close={() => {
        if (source) window.location.hash = route(project, 'datasets', dataset)
        setDraft(undefined)
      }} save={async (body, item) => {
        await api.send(item ? 'PUT' : 'POST', item ? `${path}/${segment(item.id)}` : path, body)
        remote.reload()
        if (source) window.location.hash = route(project, 'datasets', dataset)
        setDraft(undefined)
      }} remove={async item => {
        await api.send('DELETE', `${path}/${segment(item.id)}${params({ revision_id: item.revision_id })}`)
        setDraft(undefined)
        remote.reload()
      }} />}
    {editing && <Notice error={tasks.error} />}
  </>
}

function ItemEditor({ item, source, tasks, action, close, save, remove }: {
  item?: DatasetItem
  source?: Source
  tasks: Task[]
  action: ReturnType<typeof useAction>
  close: () => void
  save: (data: unknown, item?: DatasetItem) => Promise<void>
  remove: (item: DatasetItem) => Promise<void>
}) {
  const link = source ?? item?.source
  return <Panel title={item ? '创建新修订' : '新建用例'} actions={<button type="button" className="subtle" onClick={close}>关闭表单</button>}>
    <form className="stack" onSubmit={event => {
      const fields = heading(event)
      void action.perform(() => save({
        input: jsonField(fields, 'input', '用例输入'),
        expected_output: jsonField(fields, 'output', '预期输出'),
        metadata: jsonField(fields, 'metadata', '元数据', {}),
        task_ref: input(fields, 'task_ref'),
        source: input(fields, 'trace_id') ? {
          trace_id: input(fields, 'trace_id'), observation_id: input(fields, 'observation_id') || undefined,
        } : undefined,
        previous_revision_id: item?.revision_id,
      }, item))
    }}>
      <Field label="固定任务版本"><input name="task_ref" list="task-versions" defaultValue={item?.task_ref} placeholder="task@version" required />
        <datalist id="task-versions">{tasks.map(task => <option key={task.ref} value={task.ref} />)}</datalist>
      </Field>
      <div className="form-grid">
        <Field label="用例输入（JSON）"><textarea name="input" defaultValue={JSON.stringify(item?.input, null, 2) ?? '{}'} rows={5} required /></Field>
        <Field label="预期输出（JSON）"><textarea name="output" defaultValue={JSON.stringify(item?.expected_output, null, 2) ?? 'null'} rows={5} required /></Field>
      </div>
      <Field label="元数据（JSON）"><textarea name="metadata" defaultValue={JSON.stringify(item?.metadata ?? {}, null, 2)} rows={3} /></Field>
      <div className="form-grid">
        <Field label="来源追踪 ID"><input name="trace_id" defaultValue={link?.trace_id} /></Field>
        <Field label="来源观测 ID"><input name="observation_id" defaultValue={link?.observation_id} /></Field>
      </div>
      <Notice {...action} />
      <div className="actions">
        <button disabled={action.pending}>{item ? '保存新修订' : '创建用例'}</button>
        {item && <button type="button" className="danger" disabled={action.pending} onClick={() => {
          if (window.confirm('归档该用例？历史实验仍可读取固定的修订。')) void action.perform(() => remove(item))
        }}>归档用例</button>}
      </div>
    </form>
  </Panel>
}

interface VersionedRecord { ref: string, image?: string }

export function RegistryPage({ api, project, role, parts }: PageProps) {
  const registry = parts[0] === 'verifiers' ? 'verifiers' : 'tasks'
  const verifiers = registry === 'verifiers'
  const label = verifiers ? '验证器' : '任务'
  const prefix = projectPath(project)
  const path = `${prefix}/${registry}`
  const records = useKeyset<Task | Verifier>(api, path, item => item.ref)
  const verifierOptions = useRemote<Verifier[]>(api, !verifiers ? `${prefix}/verifiers` : undefined)
  const action = useAction()
  const [showForm, setShowForm] = useState(false)
  const [build, setBuild] = useState(false)
  const [image, setImage] = useState('')
  return <>
    <Header title="任务与验证器" intro="实验按版本引用任务定义与评分口径。">
      {canOperate(role) && <button className="secondary" onClick={() => setBuild(value => !value)}>{build ? '关闭构建表单' : '构建镜像'}</button>}
    </Header>
    <nav className="tabs" aria-label="登记类型">
      <a aria-current={!verifiers ? 'page' : undefined} href={route(project, 'registry')}>任务版本</a>
      <a aria-current={verifiers ? 'page' : undefined} href={route(project, 'registry', 'verifiers')}>验证器版本</a>
    </nav>
    {build && <ImageBuild api={api} project={project} useImage={reference => { setImage(reference); setShowForm(true) }} />}
    <Panel title={`${label}版本`} actions={canOperate(role) && <button type="button" className="secondary" onClick={() => setShowForm(value => !value)}>{showForm ? '关闭表单' : `发布${label}`}</button>}>
      <Notice {...records} />
      {records.value?.length ? <Table columns={['引用', '镜像摘要', '详情']}>{records.value.map(record => <RecordRow key={record.ref} record={record}>
        {'verifier_ref' in record ? <>
          <Facts rows={[["验证器", record.verifier_ref], ["指令", record.instruction]]} />
          <JsonBlock value={record.initial_files} />
        </> : <>
          <p>{record.private ? '私有验证器' : '项目验证器'}</p>
          <JsonBlock value={record.metrics} />
        </>}
      </RecordRow>)}</Table> : records.value && <Empty>此项目尚无{label}版本。</Empty>}
      <PageButtons {...records} />
    </Panel>
    {showForm && <Panel title={`发布${label}版本`}>
      <form className="stack" onSubmit={event => {
        const fields = heading(event)
        void action.perform(async () => {
          const common = {
            ref: input(fields, 'ref'),
            image: input(fields, 'image'),
            command: jsonField(fields, 'command', '启动命令', []),
          }
          await api.send('POST', path, verifiers ? {
            ...common, private: fields.has('private'),
            metrics: jsonField(fields, 'metrics', '评分指标'),
            artifacts: jsonField(fields, 'artifacts', '可读取产物', []),
          } : {
            ...common, verifier_ref: input(fields, 'verifier_ref'),
            instruction: input(fields, 'instruction'),
            initial_files: jsonField(fields, 'initial_files', '初始文件', {}),
          })
          setShowForm(false)
          records.reload()
        }, `${label}已发布。`)
      }}>
        <VersionFields image={image} setImage={setImage} />
        {verifiers ? <>
          <label className="checkbox"><input type="checkbox" name="private" defaultChecked />私有验证器</label>
          <Field label="评分指标（JSON）"><textarea name="metrics" rows={4} required defaultValue={'[{"name":"score","min":0,"max":1,"required":true}]'} /></Field>
          <Field label="可读取产物键（JSON 数组）"><textarea name="artifacts" rows={2} defaultValue="[]" /></Field>
        </> : <>
          <Field label="固定验证器版本"><input name="verifier_ref" list="verifier-versions" required placeholder="verifier@version" />
            <datalist id="verifier-versions">{verifierOptions.value?.map(verifier => <option key={verifier.ref} value={verifier.ref} />)}</datalist>
          </Field>
          <Notice error={verifierOptions.error} />
          <Field label="任务指令"><textarea name="instruction" rows={4} required /></Field>
          <Field label="初始文件（JSON 对象）"><textarea name="initial_files" rows={3} defaultValue="{}" /></Field>
        </>}
        <Notice {...action} /><div><button disabled={action.pending}>发布版本</button></div>
      </form>
    </Panel>}
  </>
}

function VersionFields({ image, setImage }: { image: string, setImage: (value: string) => void }) {
  return <>
    <div className="form-grid">
      <Field label="版本引用" hint="使用 标识@版本 格式"><input name="ref" required /></Field>
      <Field label="OCI 镜像" hint="使用包含 sha256 摘要的镜像引用"><input name="image" placeholder="registry/repository@sha256:…" value={image} onChange={event => setImage(event.target.value)} required /></Field>
    </div>
    <Field label="启动命令（JSON 数组，可选）"><textarea name="command" rows={2} /></Field>
  </>
}

function RecordRow({ record, children }: { record: VersionedRecord, children: ReactNode }) {
  return <tr><td className="identifier">{record.ref}</td><td className="identifier">{record.image ?? '—'}</td>
    <td><details><summary>查看</summary><div className="inline-data">{children}</div></details></td></tr>
}
