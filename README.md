# k8s-diag-agent

基于 `k8s.io/client-go` 实现的轻量级 Kubernetes Pod 异常检测控制器（MVP）。通过 Informer + Workqueue + Worker Pool 监听指定命名空间下的 Pod 状态变化，并在检测到异常时输出结构化诊断日志。

## 功能概览

- **命名空间级监听**：通过 `SharedInformerFactory` 监听指定命名空间中的 Pod 新增与更新事件。
- **异步队列消费**：使用 `TypedRateLimitingQueue` 解耦事件接收与处理，支持配置并发 Worker 数量及失败限速重试。
- **本地缓存诊断**：Worker 从本地 `Indexer` 缓存读取最新 Pod 对象，避免频繁请求 API Server。
- **覆盖的 Pod 异常类型**（同时检查 Init 容器与普通容器）：
  - **等待状态异常**：`CrashLoopBackOff`、`ImagePullBackOff`、`ErrImagePull`、`CreateContainerConfigError`、`CreateContainerError`、`RunContainerError`、`InvalidImageName`
  - **终止状态异常**：当前容器 `OOMKilled` 或非零退出码（`exit != 0`）；上一次终止为 `OOMKilled` 且当前尚未 `Ready`
  - **调度异常**：`PodScheduled=False` 且原因为 `Unschedulable`
  - **Pod 阶段失败**：`Phase == Failed`
  - **自动跳过**：正在删除中（`DeletionTimestamp != nil`）和已成功结束（`Phase == Succeeded`）的 Pod
- **优雅退出**：监听 `SIGINT` / `SIGTERM`，收到退出信号后关闭工作队列并等待所有 Worker 处理完退出。

## 环境要求

- Go 1.25+
- 可访问目标 Kubernetes 集群的 `kubeconfig`

## 目录结构

```text
.
├── main.go         # 参数解析、kubeconfig 加载、信号监听与控制器启动
├── controller.go   # Informer/Workqueue 控制器、Worker 消费与 Pod 异常判定逻辑
├── go.mod          # Go 模块与依赖声明（k8s.io/client-go v0.32.13）
├── go.sum
└── .gitignore
```

## 编译与运行

### 编译

```powershell
# Windows
go build -o k8s-diag-agent.exe .

# Linux / macOS
go build -o k8s-diag-agent .
```

### 运行

```powershell
.\k8s-diag-agent.exe -namespace default -workers 3
```

指定 kubeconfig 与 context 运行示例：

```powershell
.\k8s-diag-agent.exe `
    -kubeconfig $HOME\.kube\config `
    -context kind-cloudtask-dev `
    -namespace cloudtask-dev `
    -workers 3
```

### 命令行参数

| 参数 | 说明 | 默认值 |
| :--- | :--- | :--- |
| `-kubeconfig` | kubeconfig 文件路径（留空则按 client-go 默认规则加载） | `""` |
| `-context` | 使用的 kubeconfig context 名称（留空则使用当前 context） | `""` |
| `-namespace` | 监听的 Kubernetes 命名空间（不能为空） | `"default"` |
| `-workers` | 并发诊断 Worker 数量（需大于等于 1） | `3` |

## 输出示例

日志采用 `log/slog` 文本格式输出到标准输出：

```text
time=2026-12-15T20:55:29.875+08:00 level=INFO msg="controller starting" namespace=cloudtask-dev workers=3
time=2026-12-15T20:55:29.988+08:00 level=INFO msg="informer cache synced" cached_pods=10
time=2026-12-15T20:55:29.988+08:00 level=INFO msg="worker started" worker=1
time=2026-12-15T20:55:29.988+08:00 level=WARN msg="abnormal pod detected" worker=3 key=cloudtask-dev/cloudtask-migrate-v1-nplxg uid=df11d5fa-8858-46d5-9acc-a5f421b5f0fb phase=Failed reason="migrate: Error (exit=3)"
```
