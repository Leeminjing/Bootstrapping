# 部署与集成验证

Touchstone 独立部署使用控制面、评测 Worker 和分析投影。Bootstrapping 部署使用同一条评测链路，并启用优化编排与构建 Worker。

## 本机集成服务

从仓库根目录启动 Docker Linux 服务。

```sh
docker compose -f deploy/compose/compose.yaml up -d --wait
```

| 服务 | 本机地址 | 集成凭据与资源 |
| --- | --- | --- |
| PostgreSQL | `localhost:55432` | `bootstrapping` / `integration-only`，库 `bootstrapping` |
| Temporal | `localhost:57233` | 命名空间 `bootstrapping`，持久化与 Visibility 分别使用 `temporal` 和 `temporal_visibility` |
| ClickHouse | `localhost:59000`，HTTP `localhost:58123` | `bootstrapping` / `integration-only`，库 `bootstrapping` |
| S3 API | `http://localhost:59010` | `bootstrapping` / `integration-only`，桶 `bootstrapping`，签名区域 `us-east-1` |
| Keycloak | `http://localhost:58080/realms/bootstrapping` | 测试用户 `evaluator` / `integration-only`，浏览器客户端 `bootstrapping-workbench`，API audience `bootstrapping-api` |

本机服务用于数据库、编排、对象存储和登录的真实集成测试，S3 兼容端点由 SeaweedFS 提供。Keycloak 允许 `localhost` 与 `127.0.0.1` 的工作台端口 `8080` 和 Vite 端口 `5173`。管理凭据 `admin` / `integration-admin` 仅用于这个回环地址部署。 [SeaweedFS 单进程 S3 参考](https://github.com/seaweedfs/seaweedfs/wiki/Quick-Start-with-weed-mini)

在 PowerShell 7 和 OpenSSL 可用时，生成集成 BuildKit 的短期 mTLS 证书，再启动镜像构建依赖。

```powershell
pwsh -File deploy/compose/buildkit-tls.ps1
docker compose -f deploy/compose/compose.yaml --profile build up -d
```

客户端证书在 `deploy/compose/tls/client/`。BuildKit 客户端连接 `tcp://localhost:51234`，本机可经 `localhost:55000` 访问 OCI Registry，BuildKit 发布时使用 Compose 网络内的 `registry:5000`。集成 BuildKit 的 daemon 容器使用本机 Docker 子系统的特权模式，Registry 用于测试镜像交换。

启动运维观测组件时启用 `observability` profile。OTLP HTTP 在 `http://localhost:54318`，Prometheus 在 `http://localhost:59090`，Grafana 在 `http://localhost:53000`，登录为 `admin` / `integration-admin`。停止集成服务可用 `docker compose -f deploy/compose/compose.yaml down`，默认保留数据卷。

## 生产数据与外部服务

- **PostgreSQL 和 Temporal**。由数据库服务提供三个独立角色和四个数据库。[建库脚本](platform/postgres.sql) 用于空环境开通数据库，角色密码通过现有密钥管理流程设定。用与 Temporal Server 同版本的 `temporal-sql-tool` 对 `temporal` 初始化 `postgresql/v12/temporal` schema，对 `temporal_visibility` 初始化 `postgresql/v12/visibility` schema。Temporal 的默认存储指向前者，Visibility 指向后者。通过私有 TLS 或 mTLS 暴露 Temporal 前端，并创建应用使用的 namespace。 [Temporal SQL Schema 工具](https://github.com/temporalio/temporal/tree/main/tools/sql)
- **Ceph RGW**。在 Ceph 集群的 HTTPS RGW 中创建专用 S3 用户及私有桶。管理员可用 `radosgw-admin user create --uid=bootstrapping --display-name="Bootstrapping evidence"` 在受控终端生成专用凭据，再通过 S3 工具创建桶。经秘密管理系统将凭据提供给控制面，可用 scoped credentials 时仅允许目标桶操作。保持 AgentVersion 封存内容和正式证据对象可读，避免对象存储过期规则先于索引清理。 [Ceph RGW 用户管理](https://docs.ceph.com/en/latest/radosgw/admin/)
- **ClickHouse**。创建应用分析数据库，授予服务账号目标数据库的建表、读写权限。分析投影可从 PostgreSQL 已归档数据重放，正式采纳依据存于 PostgreSQL。
- **Keycloak**。使用本部署专用 realm 与 PostgreSQL `keycloak` 数据库，启用固定 HTTPS issuer。导入 [浏览器客户端模板](platform/keycloak-client.example.json)，将跳转地址和 Web origin 改为工作台的实际外部地址。客户端使用授权码与 PKCE，access token audience 为 `bootstrapping-api`。请在外部 OIDC 域名的反向代理配置对应 TLS 证书，并将公开 JWKS 与发现文档开放给工作台和控制面。 [Keycloak 主机名与 TLS](https://www.keycloak.org/server/hostname)
- **OCI Registry**。可以连接现有私有 Registry，或部署 [TLS Registry](kubernetes/registry)。部署该参考清单时为 `bootstrapping-platform` 创建 `bootstrapping-registry-tls` 和 `bootstrapping-registry-auth`，后者含 `htpasswd` 和稳定生成的 `http-secret`。Registry 域名和证书应同时适用于独立 BuildKit Worker 和执行节点上的 containerd。项目内部引用镜像摘要，仓库保留仍被固定版本引用的镜像。
- **BuildKit**。在隔离 Linux VM 使用 [rootless systemd 服务](buildkit/bootstrapping-buildkit.service) 与 [配置](buildkit/buildkitd.toml)。安装 `rootlesskit`、`slirp4netns` 和与控制面 BuildKit 客户端匹配的发行版本，将 daemon 安装为 `/usr/local/bin/buildkitd`。创建非特权服务用户 `bootstrapping-build`，给它分配 subordinate UID/GID。mTLS 服务器证书、密钥及客户端 CA 安装到 `/etc/bootstrapping-buildkit`，仅服务用户能读服务器私钥。Worker 网络仅应访问 DNS 和允许的基础镜像与发布 Registry，TCP `1234` 仅接受可信控制面的连接。私有 Registry 的 CA 应受 Worker 信任，客户端认证配置通过挂载的 Docker 配置提供。 [BuildKit rootless 指南](https://github.com/moby/buildkit/blob/master/docs/rootless.md)

## Kubernetes 控制面与执行隔离

集群需要 Cilium、可用的 DNS 代理和稳定版 `ValidatingAdmissionPolicy` API。执行节点需要 KVM 与配置过 `kata` handler 的 containerd。部署使用默认集群域 `cluster.local`。如果集群的 handler、DNS 服务标签或集群域不同，应在站点 overlay 同步覆盖 RuntimeClass、Cilium DNS 规则、回调地址以及发放的证书 SAN。

1. 标记常驻服务节点 `bootstrapping.io/node=service`，标记专用沙箱节点 `bootstrapping.io/node=execution`，在执行节点加 `bootstrapping.io/node=execution:NoSchedule` 污点。应用前检查集群中同名 RuntimeClass 的 handler 和调度设置。
2. 应用 `deploy/kubernetes/base/isolation.yaml`。它创建控制面和执行 namespace，限制执行 Pod 必须使用 Kata 和临时卷，关闭 ServiceAccount token。只有控制器账号获得执行 namespace 的 Pod 创建、读取、列举与删除权限。
3. 构建控制面和 Runner OCI 镜像并发布，记录摘要。在 `deploy/kubernetes/site/kustomization.yaml` 中通过 `resources: [../base]` 或 `resources: [../bootstrapping]` 选择独立或整合部署，通过 `images` 将 `bootstrapping-control` 映射为已发布的控制镜像摘要。Runner 镜像摘要写入下表的 Secret。
4. 配置运行凭据与端点。生产网络边界和服务出口由站点负责。控制面可连接 PostgreSQL、Temporal、ClickHouse、RGW、OIDC、BuildKit 和模型上游，执行环境仅能查询回调服务的固定 DNS 名称并连接其 TLS `9090` 端口。Verifier 的执行凭据没有模型调用权限。
5. 启动应用迁移并等待完成，再启动工作台与编排服务。迁移 Job 由站点 overlay 选择 `touchstone-migrate` 或 `bootstrapping-migrate`。

```sh
kubectl apply -k deploy/kubernetes/site -l bootstrapping.io/phase=schema
kubectl -n bootstrapping-system wait --for=condition=complete job/bootstrapping-migrate --timeout=300s
kubectl apply -k deploy/kubernetes/site
```

| 对象 | 命名空间 | 项目部署所需内容 |
| --- | --- | --- |
| Secret `bootstrapping-connections` | `bootstrapping-system` | `POSTGRES_DSN`、`TEMPORAL_ADDRESS`、`TEMPORAL_NAMESPACE`、`CLICKHOUSE_DSN`、`OIDC_ISSUER_URL`、`S3_ENDPOINT`、`S3_REGION`、`S3_BUCKET`、`BUILDKIT_ADDRESS`、`OCI_REPOSITORY_PREFIX`、`RUNNER_IMAGE_REF`、`MODEL_UPSTREAM_URL` 及标准 AWS S3 凭据 |
| Secret `bootstrapping-connections` 的可空键 | `bootstrapping-system` | `TEMPORAL_TLS_SERVER_NAME`、`TEMPORAL_TLS_CA_FILE`、`TEMPORAL_CLIENT_CERT_FILE`、`TEMPORAL_CLIENT_KEY_FILE`、`SANDBOX_IMAGE_PULL_SECRET` 和 `OTEL_ENDPOINT`，预先定义键或按站点 overlay 移除不需要的可选字段。集群内 Collector 使用 `http://otel-collector.bootstrapping-system.svc.cluster.local:4318/v1/traces` |
| Secret `bootstrapping-runner-tls` | `bootstrapping-system` | `tls.crt`、`tls.key`。证书须覆盖 `bootstrapping-runner.bootstrapping-system.svc.cluster.local` |
| ConfigMap `bootstrapping-runner-ca` | `bootstrapping-system` | `ca.crt`，签发 Runner 回调服务器证书的根。Runner 自身通过控制器取得公开 CA |
| Secret `bootstrapping-model-upstream` | `bootstrapping-system` | `token` 文件，只有可信 Worker 挂载 |
| Secret `bootstrapping-buildkit-client` | `bootstrapping-system` | `ca.crt`、`tls.crt`、`tls.key`，用于控制面向 BuildKit 发起 mTLS 连接 |
| Secret `bootstrapping-registry-client` | `bootstrapping-system` | `.dockerconfigjson`，用于发布 OCI |
| Secret `bootstrapping-temporal-client` | `bootstrapping-system` | 私有 CA 或 mTLS 时挂载。Secret 键按 `TEMPORAL_*_FILE` 设置映射到 `/mnt/temporal-client/` |
| ImagePullSecret `SANDBOX_IMAGE_PULL_SECRET` 所指定名称 | `bootstrapping-execution` | containerd 拉取私有 Agent、Task、Verifier 或 Runner 镜像使用的只读凭据 |

站点通过 HTTPS ingress 发布 `touchstone-api:8080` 的工作台及 API，限制公开访问运维 `/metrics` 路径。Runner 回调 Service 保持为集群内部地址，公开 Keycloak issuer 和浏览器客户端允许的工作台 origin 应与角色配置中的地址一致。

## 平台指标

在 `bootstrapping-system` 预置 Grafana 管理凭据和 Collector、Grafana 配置。

```sh
kubectl -n bootstrapping-system create configmap collector-config --from-file=collector.yaml=deploy/observability/collector.yaml
kubectl -n bootstrapping-system create configmap grafana-datasources --from-file=prometheus.yml=deploy/observability/grafana-prometheus.yml
kubectl apply -k deploy/kubernetes/observability
```

Grafana 凭据 Secret 名为 `bootstrapping-grafana`，键为 `username` 和 `password`。Prometheus 通过独立的只读账号发现控制面和 Worker Pod 的指标端点，并从 Collector 拉取 OTLP 指标。Collector 通过基本级别日志报告服务 span 接收情况；试验的 Trace 和 Observation 按 Touchstone 的证据和分析归档查询。

## 部署验收

- 使用 `kubectl kustomize deploy/kubernetes/base` 和 `kubectl kustomize deploy/kubernetes/bootstrapping` 核对两个部署入口。独立版本只启用评测与分析；整合版本额外启动优化 Worker。
- 在具备 KVM 的 Linux 集群提交包含私有验证器的评测及一轮优化。核对 `Agent`、`Verifier` 与 `OptimizationSession` 的沙箱归属、`runtimeClassName`、节点、资源回收与已归档证据，测试并发和取消后的环境回收。
- 在隔离验收集群用无害探针检查执行 Pod 可连续访问 Runner TLS 回调。验证到 PostgreSQL、Ceph RGW、ClickHouse、Kubernetes API、模型上游和其他试验 Pod 的直连受阻，私有验证器无法通过可信网关调用模型。
- 在发布入口构建测试任务镜像，确认输出为 registry digest 并可从执行节点拉取。真实模型调用和 Ceph RGW 与 Keycloak 的生产端联调使用对应已授权服务。
