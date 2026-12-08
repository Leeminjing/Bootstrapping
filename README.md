# Bootstrapping 与 Touchstone

Touchstone 可以独立部署，负责用例修订、实验执行、证据归档与结果分析。Bootstrapping 使用同一评测入口构建和验证候选版本，并根据正式评测结果采用、保留或回退 Agent 版本。

控制面、Worker、工作台与运行镜像的职责见 [技术选型](Technology.md)。业务行为及验收口径见 [预计变更](DecisionTree.md)。

## 从干净检出验证

安装 Go 1.26.5、Node.js 22 或更新版本、Python 3.12 和 Docker。以下为本地和 CI 共用的检查入口。

```powershell
go mod download
go test ./...
go vet ./...
npm --prefix web ci
npm --prefix web run build
python -m pip install -e "./runner[optimizer]" pytest
python -m pytest runner/tests
```

带数据库的测试通过测试环境变量接入独立容器。使用 [集成环境](deploy/compose/compose.yaml) 启动依赖，测试结束后用 `docker compose -f deploy/compose/compose.yaml down` 停止该环境。

```powershell
docker compose -f deploy/compose/compose.yaml up -d postgres temporal clickhouse s3 keycloak
$env:BOOTSTRAPPING_TEST_POSTGRES_DSN = 'postgres://bootstrapping:integration-only@127.0.0.1:55432/bootstrapping?sslmode=disable'
go test -count=1 ./...
```

API、Keycloak、Temporal、S3 和 ClickHouse 的组合验收使用 [实际服务集成入口](integration/README.md)。

真实执行隔离验收需要 Linux/KVM、Kata RuntimeClass 和 Cilium。部署清单包括 [Touchstone](deploy/kubernetes/base) 和 [Bootstrapping](deploy/kubernetes/bootstrapping) 的入口，并为正式存储、编排、对象存储、OIDC、镜像构建和遥测配置依赖。

## 构建与启动

```powershell
docker build -t bootstrapping-control .
docker build -f runner/Dockerfile -t bootstrapping-runner .
```

服务读取 `--config` 指定的 JSON。配置字符串中的 `${变量名}` 在启动时展开。数据库连接、对象存储与上游模型凭据通过部署注入。生产运行镜像以 OCI 摘要交给沙箱控制器。控制面容器包含工作台的静态文件。

| 部署 | 迁移 | API | Worker |
| --- | --- | --- | --- |
| Touchstone | `touchstone-migrate` | `touchstone-api` | `touchstone-worker` |
| Bootstrapping | `bootstrapping-migrate` | `bootstrapping-api` | `touchstone-worker` 和 `bootstrapping-worker` |

先运行对应的迁移命令，然后使用相同配置启动 API 和 Worker。迁移以事务、校验和及数据库锁保护重入。Touchstone 的迁移入口可在没有 RSI 表的数据库中独立使用。

## 常用入口

- 工作台通过同源 OIDC 登录。创建项目后可以创建数据集、发布固定 Task 和 Verifier、登记 Agent 版本，再提交实验。用例编辑会追加修订。观察历史实验时可下钻到每次 Trial，包括失败、重试、评分和文件。
- Bootstrapping 工作台可以封存初始 Agent、提交带预算的优化运行，并查看提案、会话、Cell、候选与版本决策。授权的项目管理员可以回退到同一 Agent 的历史封存版本。
- API 定义见 [OpenAPI](internal/httpapi/openapi.yaml)，运行时也可通过 `GET /api/v1/openapi.yaml` 获取。长任务使用带授权的 SSE；断线后可重新读取已提交的进度。分析投影从 PostgreSQL Outbox 重放，正式评分及采纳证据直接从 PostgreSQL 查询。
- Agent 与 Verifier 的 Python SDK 位于 [runner/touchstone_sdk](runner/touchstone_sdk)。任务镜像按 JSON 标准输入接收运行数据，按标准输出返回结果。平台 Runner 内部协议定义在 [api/runner](api/runner)。
- 评测和优化使用模型上游公布的不可变版本 ID。可信网关要求响应返回相同版本 ID，并在执行时应用冻结的生成参数。部署时应避免在这些运行参数中填入会重指向的常用模型别名。
