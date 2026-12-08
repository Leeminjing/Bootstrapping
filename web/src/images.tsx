import { useState } from 'react'
import { bytesAsBase64, projectPath } from './api'
import { Field, heading, input, Notice, Panel, useAction, type PageProps } from './ui'

interface BuiltImage { image_ref: string, digest: string }

function asFile(value: FormDataEntryValue): value is File {
  return value instanceof File && Boolean(value.name)
}

export function ImageBuild({ api, project, useImage }: Pick<PageProps, 'api' | 'project'> & { useImage: (reference: string) => void }) {
  const [result, setResult] = useState<BuiltImage>()
  const [key, setKey] = useState(() => crypto.randomUUID())
  const action = useAction()
  return <Panel title="构建 OCI 镜像">
    <form className="stack" onSubmit={event => {
      const fields = heading(event)
      void action.perform(async () => {
        const sourceFiles = [...fields.getAll('files'), ...fields.getAll('directory')].filter(asFile)
        const files = await Promise.all(sourceFiles.map(async file => ({
          path: file.webkitRelativePath.split('/').slice(1).join('/') || file.name,
          content: bytesAsBase64(new Uint8Array(await file.arrayBuffer())),
        })))
        const body = { name: input(fields, 'name'), dockerfile: String(fields.get('dockerfile') ?? ''), files }
        setResult(await api.send<BuiltImage>('POST', `${projectPath(project)}/images/build`, body, key))
      })
    }}>
      <Field label="镜像名"><input name="name" required /></Field>
      <Field label="Dockerfile"><textarea name="dockerfile" rows={7} required /></Field>
      <div className="form-grid">
        <Field label="构建上下文文件" hint="单个文件以原名称放在上下文根目录。"><input type="file" name="files" multiple /></Field>
        <Field label="构建上下文目录" hint="上传并保留目录内的相对路径。"><input type="file" name="directory" multiple ref={node => { node?.setAttribute('webkitdirectory', '') }} /></Field>
      </div>
      <Notice error={action.error} />
      {action.pending && <p className="notice" role="status">正在构建并推送镜像。构建可能用时数分钟。</p>}
      {result && <p className="notice notice-success identifier">{result.image_ref}</p>}
      <div className="actions">
        <button disabled={action.pending || Boolean(result)}>构建镜像</button>
        {result && <>
          <button type="button" className="secondary" onClick={() => useImage(result.image_ref)}>在版本中使用此镜像</button>
          <button type="reset" className="subtle" onClick={() => { setKey(crypto.randomUUID()); setResult(undefined) }}>构建其他镜像</button>
        </>}
      </div>
    </form>
  </Panel>
}
