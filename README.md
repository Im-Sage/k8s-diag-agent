# k8s-diag-agent

[![CI](https://github.com/Im-Sage/k8s-diag-agent/actions/workflows/ci.yaml/badge.svg)](https://github.com/Im-Sage/k8s-diag-agent/actions/workflows/ci.yaml)

基于纯 Go 与原生 `k8s.io/client-go` 实现的 Kubernetes 异常 Pod 自动诊断控制器。通过 `SharedInformer` 实时感知 Pod 状态变化，利用 `Indexer` 本地缓存与限速 `Workqueue` 实现多 Worker 异步调度，结合原生 `net/http` OpenAI 兼容 Chat Completions Tool Calling 接口，让模型按需调用只读工具采集故障现场证据并生成结构化根因分析。

项目严格保持只读：仅监听原生 Pod 资源，不引入 CRD、控制器框架或 Agent 框架，不包含任何修改集群资源或自动修复的能力。

## 核心特性

- **实时异常感知**：基于 `SharedInformer` 监听指定命名空间的 Pod 新增、更新、删除及 `DeletedFinalStateUnknown` 墓碑事件。
- **异步缓存驱动**：`Indexer` 本地缓存与 `TypedRateLimitingQueue` 解耦事件接收与耗时诊断，支持多 Worker 并发处理。
- **去重与有限退避**：利用 Workqueue 保证同 Key 串行、不同 Key 并发，失败后执行有上限的指数退避。
- **故障冷却机制**：按 `(Pod UID, 容器名, 故障类别)` 识别同一故障，抑制周期性状态跳变引发的重复诊断。
- **三类只读现场工具**：提供 `pod_summary`（缓存快照及直接 Controller Owner 信息）、`pod_events`（按 Pod UID 过滤）、`pod_logs`（支持 `previous=true/false` 与读取后 UID 复核）。
- **原生多轮 Tool Calling**：标准库 `net/http` 实现 OpenAI 兼容协议，支持 JSON Schema、`tool_call_id` 关联、Gemini `extra_content` 透传、调用轮次/数量限制与总超时控制。
- **结构化输出与通知**：强制校验 `root_cause`、`evidence`、`next_check` JSON 字段；支持可选 JSON Webhook 通知。
- **无模型降级模式**：未配置 `DIAG_MODEL` 时自动运行在仅证据采集模式，直接输出摘要、事件与日志到 `slog`。
- **云原生交付**：支持 `kubeconfig` 与 `InClusterConfig`，提供静态编译 `scratch` 非 root 镜像（`65532:65532`）与最小只读 RBAC 清单。

## 系统架构

下图保留了项目最初的控制器数据流图与细化说明（对应早期 MVP 阶段，未包含后续补充的删除墓碑清理、故障冷却重试、多轮 Tool Calling 与 Webhook 分支）：

![控制器基础流程图](./liuchengtu.png)

![SharedInformer 与 Workqueue 数据全链路图](./数据全链路图.png)

补充后的完整处理链路如下：

```mermaid
flowchart LR
    API["Kubernetes API Server"] -->|List / Watch| Ref["Reflector"]
    Ref --> Delta["DeltaFIFO"]
    Delta -->|"1. 先写入缓存"| Idx["Indexer (本地只读缓存)"]
    Delta -.->|"2. 后分发通知"| EH["EventHandler (Add / Update / Delete)"]
    EH -->|"namespace/name Key"| WQ["TypedRateLimitingQueue"]
    WQ --> Workers["Workers (默认 3)"]
    Workers -->|"GetByKey 读取最新状态"| Idx
    Workers --> Check{"删除 / 健康 / 冷却 / 退避"}
    Check -->|"需诊断且未启用模型"| Collect["串行只读采集"]
    Check -->|"需诊断且启用模型"| LLM["Chat Completions Tool Calling"]
    LLM <-->|"pod_summary / pod_events / pod_logs"| Tools["只读现场工具"]
    Tools -->|"Events / Logs / UID 复核"| API
    LLM --> Out["slog 结构化诊断输出"]
    Out -->|"可选"| WH["JSON Webhook"]
```

> 说明：`SharedInformer` 在处理 `DeltaFIFO` 中的变更时，先同步更新 `Indexer` 缓存，随后再向已注册的 `EventHandler` 分发事件通知。`Indexer` 本身是被动的本地内存存储，并不主动推送事件。

## 核心设计

### 关键设计决策

- **Workqueue 只存 Key**：仅保存 `namespace/name` 字符串，避免队列积压过期 Pod 对象快照，也便于在排队期间合并同一资源的多次变更。
- **Worker 从 `Indexer` 读取最新状态**：执行时按 Key 查询缓存快照，自动跳过已恢复或已删除的 Pod，减少对 API Server 的重复请求。
- **耗时诊断移出 Informer 回调**：`EventHandler` 仅执行入队操作并立即返回，避免阻塞 `SharedInformer` 的事件分发循环。
- **Events 与 Logs 通过 Clientset 直查**：全量缓存所有 Events 和容器日志内存开销过大且缺乏必要；按需直查并配合超时与字节截断更可控。
- **同时保留队列去重与业务冷却**：Workqueue 的 `dirty`/`processing` 仅防止同一 Key 在处理期间并发重复消费，一旦 `Done` 即释放；业务冷却（`faultState`）负责在诊断完成或重试耗尽后继续抑制同一故障的重复触发。
- **按 `(Pod UID, 容器名, 故障类别)` 识别故障**：`Error (exit=1)` 与 `CrashLoopBackOff` 归为同一 `ContainerCrash` 类别，避免状态跳变穿透冷却；同时通过 `Pod UID` 区分同名重建的新 Pod。
- **单副本 + 多 Worker**：Deployment 固定 `replicas: 1`、`strategy: Recreate`，避免多副本共享状态协调复杂度（不引入 Leader Election 或外部存储），通过单进程多 Worker 提升不同 Pod 的并发诊断能力。
- **防止模型无限调用工具**：前 3 轮允许工具调用且第 1 轮设置 `tool_choice: "required"`；第 4 轮移除 `tools` 并提示模型输出最终 JSON；同时限制单轮工具调用数、拒绝重复/非法 `tool_call_id` 并施加总超时。
- **日志截断、HTTP 超时与优雅退出**：日志流使用 4 KiB 缓冲循环覆盖，仅保留末尾 16 KiB 并处理 UTF-8 边界；所有外部调用绑定带超时的 `context.Context` 并限制响应体读取上限；收到 `SIGINT`/`SIGTERM` 后先关闭队列，再等待 Worker 退出并停止 Informer。

### 当前运行参数（源码常量）

| 参数 | 当前值 | 源码位置 |
| :--- | :--- | :--- |
| 默认 Worker 数量 | `3` | `main.go` (`-workers`) |
| 诊断总超时 | `45s` | `llm.go` (`diagnosisTimeout`) |
| 单项采集超时 | `5s` | `collector.go` (`collectTimeout`) |
| Webhook 超时 | `3s` | `controller.go` (`webhookTimeout`) |
| 最大工具调用轮次 | `3`（第 4 轮禁止工具并要求输出 JSON） | `llm.go` (`maxToolRounds`) |
| 单轮最大工具调用数 | `4` | `llm.go` (`maxCallsPerRound`) |
| 最大重试次数 | `3`（含首次共最多 4 次） | `controller.go` (`maxRetries`) |
| 指数退避延迟 | 初始 `2s`，上限 `8s`（`2s` / `4s` / `8s`） | `controller.go` (`retryBaseDelay` / `retryMaxDelay`) |
| 故障冷却时间 | `2m` | `controller.go` (`cooldownPeriod`) |
| 摘要输出上限 | `4 KiB` | `collector.go` (`maxSummaryBytes`) |
| Events 采集上限 | 最新 `10` 条，单页 `Limit=100`，输出上限 `4 KiB` | `collector.go` (`maxEvents` / `maxEventsBytes`) |
| 日志采集限制 | 末尾 `100` 行，字节上限 `16 KiB` | `collector.go` (`logTailLines` / `maxLogBytes`) |
| 模型响应体上限 | `256 KiB` | `llm.go` (`maxResponseBytes`) |

## 快速启动

以下命令适用于 Windows PowerShell（需 Go 1.25+ 与可访问目标集群的 `kubeconfig`）：

```powershell
git clone https://github.com/Im-Sage/k8s-diag-agent.git
cd k8s-diag-agent
go mod download
go build -o k8s-diag-agent.exe .
```

使用默认 `kubeconfig` 启动（未设置 `DIAG_MODEL` 时自动进入仅证据采集模式）：

```powershell
.\k8s-diag-agent.exe -namespace default -workers 3
```

显式指定 `kubeconfig`、`context` 与 `namespace`：

```powershell
.\k8s-diag-agent.exe `
    -kubeconfig $HOME\.kube\config `
    -context kind-cloudtask-dev `
    -namespace cloudtask-dev `
    -workers 3
```

启用大模型 Tool Calling 诊断模式：

```powershell
$env:DIAG_MODEL = "<your-model-name>"
$env:OPENAI_BASE_URL = "https://<openai-compatible-host>/v1"
$env:OPENAI_API_KEY = "<your-api-key>"
# 可选：启用结构化诊断 JSON Webhook
# $env:DIAG_WEBHOOK_URL = "https://<your-webhook-endpoint>"

.\k8s-diag-agent.exe `
    -context kind-cloudtask-dev `
    -namespace cloudtask-dev `
    -workers 3
```

### 命令行参数

| 参数 | 说明 | 默认值 |
| :--- | :--- | :--- |
| `-kubeconfig` | `kubeconfig` 文件路径（留空按 client-go 默认规则加载） | `""` |
| `-context` | 使用的 `kubeconfig` context 名称（留空使用当前 context） | `""` |
| `-namespace` | 监听的命名空间（不能为空） | `"default"` |
| `-workers` | 并发诊断 Worker 数量（需 `>= 1`） | `3` |
| `-in-cluster` | 使用 Pod ServiceAccount 凭证（不可与 `-kubeconfig` 或 `-context` 同时指定） | `false` |

### 环境变量

| 变量 | 必填 | 说明 |
| :--- | :--- | :--- |
| `DIAG_MODEL` | 否 | 模型名称。为空或仅空白字符时禁用模型，仅运行证据采集模式。 |
| `OPENAI_BASE_URL` | 启用模型时必填 | OpenAI 兼容 API 基础地址（仅允许 `http`/`https`，不允许携带用户信息、查询参数或 Fragment）。程序会去除首尾空白及末尾 `/`，并直接拼接 `/chat/completions`。 |
| `OPENAI_API_KEY` | 否 | Bearer Token。为空时不发送 `Authorization` 请求头（兼容无需鉴权的本地服务）。 |
| `DIAG_WEBHOOK_URL` | 否 | 可选 JSON Webhook 地址（仅允许 `http`/`https`，不允许用户信息或 Fragment；允许查询参数）。 |

## Kubernetes 集群部署

仓库提供的 [Dockerfile](./Dockerfile) 采用三阶段静态编译（`CGO_ENABLED=0`），最终基于 `scratch` 并拷贝 CA 根证书，以 `65532:65532` 非 root 用户运行。部署清单位于 [deploy/agent.yaml](./deploy/agent.yaml)，目标命名空间为 `cloudtask-dev`，默认镜像为 `k8s-diag-agent:day5`。

### 1. 构建镜像并导入 kind 集群

```powershell
docker build -t k8s-diag-agent:day5 .
kind load docker-image k8s-diag-agent:day5 --name cloudtask-dev
```

### 2. 配置可选模型 Secret

`deploy/agent.yaml` 通过 `envFrom` 引用可选 Secret `k8s-diag-agent-llm`（`optional: true`）。不创建该 Secret 时 Agent 以仅证据采集模式运行；如需启用模型诊断，可由具备权限的操作员创建：

```powershell
kubectl -n cloudtask-dev create secret generic k8s-diag-agent-llm `
    --from-literal=DIAG_MODEL="<your-model-name>" `
    --from-literal=OPENAI_BASE_URL="https://<openai-compatible-host>/v1" `
    --from-literal=OPENAI_API_KEY="<your-api-key>"
```

### 3. 部署并查看日志

```powershell
kubectl apply -f deploy/agent.yaml
kubectl -n cloudtask-dev rollout status deployment/k8s-diag-agent
kubectl -n cloudtask-dev logs -f deployment/k8s-diag-agent
```

> 权限区分：执行 `kubectl apply` 与创建 Secret 需要**操作员自身**具备部署与 Secret 管理权限；**Agent 进程自身**以 `ServiceAccount/k8s-diag-agent` 运行，仅通过 `Role` + `RoleBinding` 获得命名空间级最小只读权限。

### 4. ServiceAccount 与最小权限 RBAC

| 资源 | 动词 | 用途 |
| :--- | :--- | :--- |
| `pods` | `get`, `list`, `watch` | Informer 监听及 `pod_logs` 读取后的 Pod UID 复核 |
| `pods/log` | `get` | 读取故障容器当前或上一次运行日志 |
| `events` | `list` | 按 Pod UID 过滤关联事件 |

可通过以下命令执行正向与反向权限校验：

```powershell
# 正向校验（预期输出 yes）
kubectl auth can-i get pods -n cloudtask-dev --as=system:serviceaccount:cloudtask-dev:k8s-diag-agent
kubectl auth can-i list pods -n cloudtask-dev --as=system:serviceaccount:cloudtask-dev:k8s-diag-agent
kubectl auth can-i watch pods -n cloudtask-dev --as=system:serviceaccount:cloudtask-dev:k8s-diag-agent
kubectl auth can-i get pods/log -n cloudtask-dev --as=system:serviceaccount:cloudtask-dev:k8s-diag-agent
kubectl auth can-i list events -n cloudtask-dev --as=system:serviceaccount:cloudtask-dev:k8s-diag-agent

# 反向校验（预期输出 no）
kubectl auth can-i delete pods -n cloudtask-dev --as=system:serviceaccount:cloudtask-dev:k8s-diag-agent
kubectl auth can-i patch pods -n cloudtask-dev --as=system:serviceaccount:cloudtask-dev:k8s-diag-agent
kubectl auth can-i get secrets -n cloudtask-dev --as=system:serviceaccount:cloudtask-dev:k8s-diag-agent
kubectl auth can-i list pods -A --as=system:serviceaccount:cloudtask-dev:k8s-diag-agent
```

## 只读诊断能力

### 支持的异常判定（`abnormalReason`）

检查顺序依次为：跳过删除中（`DeletionTimestamp != nil`）和已成功结束（`Phase == Succeeded`）的 Pod；然后检查 Init 容器与普通容器状态、Pod 调度条件和整体阶段，返回首个匹配项：

| 状态来源 | 匹配条件 | 故障分类 (`group`) |
| :--- | :--- | :--- |
| 容器 Waiting | `CrashLoopBackOff`（且上一次终止为 `OOMKilled`） | `OOMKilled` |
| 容器 Waiting | `CrashLoopBackOff`（其他情况） | `ContainerCrash` |
| 容器 Waiting | `ImagePullBackOff`、`ErrImagePull` | `ImagePull` |
| 容器 Waiting | `CreateContainerConfigError`、`CreateContainerError`、`RunContainerError`、`InvalidImageName` | 同 Waiting Reason |
| 容器 Terminated | `Reason == OOMKilled` | `OOMKilled` |
| 容器 Terminated | `ExitCode != 0` | `ContainerCrash` |
| 容器 LastTerminationState | `Reason == OOMKilled` 且当前 `!Ready` | `OOMKilled` |
| Pod Condition | `PodScheduled=False` 且 `Reason == Unschedulable` | `Unschedulable` |
| Pod Phase | `Phase == Failed` | `pod.Status.Reason`（为空时为 `PodFailed`） |

### 只读工具

| 工具名 | 参数 | 数据来源与约束 |
| :--- | :--- | :--- |
| `pod_summary` | `{}` | 读取 `Indexer` 本地缓存快照（不发 API 请求、不修改缓存对象），包含容器状态、退出码、重启次数、内存限制及直接 Controller Owner（`controllerKind` / `controllerName`，无则标记 `none`）。 |
| `pod_events` | `{}` | 按 `involvedObject.kind=Pod` 与 `involvedObject.uid` 过滤查询当前命名空间 Events，分页获取并保留最新 10 条。 |
| `pod_logs` | `{"previous": boolean}` | 读取故障容器末尾 100 行（上限 16 KiB，`previous=true` 读上一次终止实例，`false` 读当前实例）；读取完成后调用 `Pods().Get` 复核 Pod UID，若诊断途中同名重建则返回错误。 |

- 目标 `namespace`、`pod` 与 `container` 由控制器 Worker 固定传入，模型不能指定任意资源或越权访问其他命名空间。
- 单项工具执行失败时，错误以 `tool error: ...` 形式回传给模型作为上下文，不中断整轮取证；但若全程零次工具成功，则拒绝输出诊断结论。
- 最终诊断 JSON 必须包含非空的 `root_cause`、`evidence`（字符串数组且元素非空）和 `next_check`。

## 真实双项目联动故障案例

本节记录 `k8s-diag-agent` 与业务项目 [cloudtask-go](https://github.com/Im-Sage/cloudtask-go) 在本地 `kind` 集群中的一次真实故障诊断演练数据。

### 实验环境与故障注入

- **集群 / 命名空间**：`kind-cloudtask-dev` / `cloudtask-dev`
- **业务容器 / 镜像**：`cloudtask-api` / `ghcr.io/im-sage/cloudtask-api:sha-cc3fe02`
- **Agent 部署方式**：集群内 `InClusterConfig` + `ServiceAccount` + `Role` + `RoleBinding`，`workers=3`
- **诊断模型**：`gemini-3.5-flash-lite`
- **注入方式**：读取现有 CloudTask Deployment 的真实容器配置，通过独立 Kubernetes Job（`restartPolicy: OnFailure`，独立标签隔离原业务 Service 流量）运行相同镜像，仅覆盖环境变量 `PG_MAX_CONNS=invalid-37b94cfa`。原业务 Deployment 未做修改且保持正常运行。

### 故障现场与真实根因

- **故障 Pod**：`cloudtask-api-day6-27f91c5d-95z5x`（UID：`ecb6ea91-2a18-4551-9ceb-cc10b743216e`）
- **观察状态**：Pod Phase 为 `Running`，容器在 `Error (exit=1)` 与 `CrashLoopBackOff` 之间切换，均被统一归类为 `ContainerCrash`。
- **真实根因**：`cloudtask-go` 的 `config.Load()` 使用 `strconv.ParseInt` 解析 `PG_MAX_CONNS`，由于值 `"invalid-37b94cfa"` 不是合法的 `int32` 整数，配置加载失败，`app.Run()` 返回错误，`main()` 记录错误后执行 `os.Exit(1)`。故障发生在数据库连接池初始化之前。

### 诊断时间线（UTC）

| 时间 | 事件 |
| :--- | :--- |
| `2026-12-22 03:45:25.291` | Worker 1 检测到异常 Pod |
| `2026-12-22 03:45:26.969` | Round 1：`pod_summary` 成功（816 bytes） |
| `2026-12-22 03:45:27.035` | Round 1：`pod_events` 成功（736 bytes） |
| `2026-12-22 03:45:27.041` | Round 1：`pod_logs` 成功（115 bytes） |
| `2026-12-22 03:45:28.330` | Round 2：`pod_logs` 成功（253 bytes） |
| `2026-12-22 03:45:33.721` | 模型完成结构化根因诊断 |
| `2026-12-22 03:45:33.721` | 同一 Pod 再次上报 `CrashLoopBackOff`，命中 `cooldown`（剩余 `2m0s`） |

### 实际诊断结果摘录（整理版本）

```json
{
  "root_cause": "应用启动时配置加载失败：环境变量 PG_MAX_CONNS 的值 \"invalid-37b94cfa\" 不是合法的 int32 整数，导致进程解析报错并以 exit=1 退出。属于配置错误，非资源或镜像问题（根因已由日志确认）。",
  "evidence": [
    "当前容器日志显示配置加载失败：PG_MAX_CONNS 必须是 int32 范围内的整数，strconv.ParseInt 返回 invalid syntax",
    "Pod Summary 显示 Terminated、reason=Error、exitCode=1、ready=false、memoryLimit=256Mi，无 OOMKilled 迹象",
    "Events 显示 BackOff，镜像已存在于节点，容器 Created / Started count=2",
    "历史日志未能提供有效信息，随后通过当前实例日志完成取证"
  ]
}
```

> 说明：上述摘录省略了该次演练原始输出中的 `next_check` 字段。演练当时 `pod_summary` 尚未包含 `OwnerReference` 信息，`systemPrompt` 也缺少对资源名及参数范围推断的约束，导致模型在根因正确的前提下给出了未经证实的 Deployment 名称及参数推荐范围。现已通过 `metav1.GetControllerOf(pod)` 补充 `controllerKind`/`controllerName` 并收紧 `systemPrompt` 约束修复。

### 单次演练实测指标

- 工具调用轮次：`2` 轮，共 `4` 次工具调用，工具结果累计 `2000 bytes`
- 模型 HTTP 请求总数：`3` 次（含最终生成结论请求）
- 诊断重试次数：`0`
- 冷却拦截：观察到 `1` 次 `CrashLoopBackOff` 命中 `cooldown`
- 单次诊断耗时：`8.430s`（仅代表本次演练中从 Worker 检测到异常至输出诊断结论的单次观测值，不代表平均延迟、P99、故障恢复时间或普遍性能承诺）

## 测试与 CI

项目使用 `client-go` 的 `fake.NewSimpleClientset`、标准库 `httptest` 与 Go `testing/synctest`，无需真实 Kubernetes 集群或外部模型服务即可执行测试，覆盖异常分类、故障冷却与 UID 重置、旧延迟任务防吞没、工具调用闭环与 Gemini `extra_content` 透传、重试退避上限及 `pod_summary` OwnerReference 读取。

本地检查命令：

```powershell
go vet ./...
go test -count=1 ./...
go test -race -count=1 ./...
```

若 Windows 环境未安装 GCC/MinGW，可复用 `Dockerfile` 的 `source` 阶段在 Linux 容器中运行 Race Detector：

```powershell
docker build --target source -t k8s-diag-agent:source .
docker run --rm k8s-diag-agent:source go test -race -count=1 ./...
```

GitHub Actions 工作流（[.github/workflows/ci.yaml](./.github/workflows/ci.yaml)）在推送或 PR 至 `main` 时依次执行依赖校验、`go mod tidy -diff`、`gofmt`、`go vet`、`go test -race -count=1 -v ./...`、`go build` 以及 Docker 镜像构建与非 root 用户（`65532:65532`）检查。

## 项目结构

```text
.
├── main.go                     # CLI 参数解析、kubeconfig/InClusterConfig 加载、信号处理与启动
├── controller.go               # SharedInformer/Workqueue 控制器、故障分组、冷却退避、Webhook
├── collector.go                # 只读现场采集：podSummary、podEvents、podLogs 与字节截断
├── llm.go                      # 原生 HTTP OpenAI 兼容 Tool Calling 客户端与诊断循环
├── controller_test.go          # 异常判定、冷却、synctest 重试与 OwnerReference 单元测试
├── llm_test.go                 # 多轮 Tool Calling、extra_content 与错误回传测试
├── day4_smoke_test.go          # 退避、重试耗尽、UID 重建与墓碑清理集成烟雾测试
├── Dockerfile                  # 三阶段静态编译非 root scratch 镜像
├── .dockerignore               # 最小构建上下文白名单
├── deploy/agent.yaml           # ServiceAccount、最小只读 Role/RoleBinding 与 Deployment
├── .github/workflows/ci.yaml   # GitHub Actions CI 工作流
├── liuchengtu.png              # 控制器基础流程图
└── 数据全链路图.png             # SharedInformer 与 Workqueue 数据全链路图
```
