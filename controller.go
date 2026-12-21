package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
)

const (
	cooldownPeriod = 2 * time.Minute
	maxRetries     = 3
	retryBaseDelay = 2 * time.Second
	retryMaxDelay  = 8 * time.Second
	webhookTimeout = 3 * time.Second
)

// fault 用于判断是否属于同一次故障。
type fault struct {
	uid       types.UID
	container string
	group     string
}

type faultState struct {
	fault           // 这个key最近在处理哪个故障
	mode  string    // 处于什么模式？
	until time.Time // 冷却事件什么时候结束？
}

type Controller struct {
	llm     *llmClient
	client  kubernetes.Interface
	indexer cache.Indexer
	queue   workqueue.TypedRateLimitingInterface[string]
	// key 为 namespace/name，value 为 faultState。
	states  sync.Map
	limiter workqueue.TypedRateLimiter[string]
	webhook string
}

func newController(
	client kubernetes.Interface,
	indexer cache.Indexer,
	llm *llmClient,
) (*Controller, error) {
	webhook := strings.TrimSpace(os.Getenv("DIAG_WEBHOOK_URL"))
	if webhook != "" {
		u, err := url.Parse(webhook)
		if err != nil ||
			u.Host == "" ||
			(u.Scheme != "http" && u.Scheme != "https") ||
			u.User != nil ||
			u.Fragment != "" {
			return nil, fmt.Errorf("invalid DIAG_WEBHOOK_URL")
		}
	}

	limiter := workqueue.NewTypedItemExponentialFailureRateLimiter[string](
		retryBaseDelay,
		retryMaxDelay,
	)

	return &Controller{
		client:  client,
		indexer: indexer,
		llm:     llm,
		limiter: limiter,
		queue:   workqueue.NewTypedRateLimitingQueue(limiter),
		webhook: webhook,
	}, nil
}

func runController(
	ctx context.Context,
	client kubernetes.Interface,
	namespace string,
	workers int,
) error {
	// 启动llm
	llm, err := loadLLM()

	if err != nil {
		return err
	}

	if llm != nil {
		slog.Info("tool calling enabled",
			"model", llm.model,
			"timeout", diagnosisTimeout,
		)
	} else {
		slog.Info("tool calling disabled, using evidence collector only")
	}

	factory := informers.NewSharedInformerFactoryWithOptions(
		client, // 这里的client就是ClientSet
		0,
		informers.WithNamespace(namespace), // 负责监听的命名空间范围
	)

	// 得到一个专门负责监听Pod的Inform
	informer := factory.Core().V1().Pods().Informer()

	// limiter := workqueue.NewTypedItemExponentialFailureRateLimiter[string](
	// 	retryBaseDelay,
	// 	retryMaxDelay,
	// )

	// c := &Controller{
	// 	llm:    llm,
	// 	client: client,
	// 	// Controller和Worker负责使用缓存，Informer负责写入和更新缓存
	// 	indexer: informer.GetIndexer(),
	// 	queue:   workqueue.NewTypedRateLimitingQueue(limiter),
	// 	limiter: limiter,
	// }

	c, err := newController(client, informer.GetIndexer(), llm)
	if err != nil {
		return err
	}
	defer c.queue.ShutDown()

	slog.Info("diagnosis policy",
		"cooldown", cooldownPeriod,
		"max_retries", maxRetries,
		"retry_base", retryBaseDelay,
		"retry_max", retryMaxDelay,
		"webhook_enabled", c.webhook != "",
	)

	// 注册事件处理函数，告诉Informer，收到Pod变化时应该调用哪个函数
	registration, err := informer.AddEventHandler(
		cache.ResourceEventHandlerFuncs{
			AddFunc: c.enqueue, // 收到Pod新增事件时调用c.enqueue(obj)
			UpdateFunc: func(_, newObj any) {
				c.enqueue(newObj)
			},
			DeleteFunc: c.enqueue, // 收到删除事件时也放入工作队列,放入的是删除前最后的obj，断联是DeletedFinalStateUnknown
		},
	)
	if err != nil {
		return fmt.Errorf("register event handler: %w", err)
	}

	// 启动Informer
	factory.Start(ctx.Done())
	defer factory.Shutdown()

	// 等待缓存同步完成
	if !cache.WaitForCacheSync(
		ctx.Done(),
		informer.HasSynced,
		registration.HasSynced,
	) {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("informer cache sync failed")
	}

	slog.Info("informer cache synced",
		"cached_pods", len(c.indexer.List()),
	)

	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1) // 计数器+1

		go func(workerID int) {
			defer wg.Done() // 计数器-1

			slog.Info("worker started", "worker", workerID)

			// 当前context处于正常状态
			for ctx.Err() == nil {
				// 若processNextItem返回true，则不进入if，如果满足ctx.Err，则继续处理队列中的任务
				if !c.processNextItem(ctx, workerID) {
					break
				}
			}
			slog.Info("worker stopped", "worker", workerID)
		}(i + 1)
	}

	// 当程序正常运行时，主协程将阻塞在这里，当用户按下ctrl+C，ctx.Done对应的channel被关闭，主协程就会继续向下执行
	<-ctx.Done()

	slog.Info("shutdown signal received")

	c.queue.ShutDown()
	wg.Wait() // 等待计数器归零，保证主函数退出之前，各个Goroutine全部结束

	return nil
}

// pod事件入队，参数是pod对象
// 接收 Pod 事件，提取资源 Key 并放入工作队列。
// 统一处理新增、更新、删除及墓碑对象，提取资源key放入工作队列
// 墓碑对象（Tombstone）是指资源已经被删除，但 Informer 没有收到正常删除事件时，用来传递删除信息的特殊对象。
func (c *Controller) enqueue(obj interface{}) {
	// key, err := cache.MetaNamespaceKeyFunc(obj)

	// 内部源码
	/**
		// 判断obj是不是DeletedFinalStateUnknown类型
		if d, ok := obj.(DeletedFinalStateUnknown); ok {
	    return d.Key, nil
	}
		ok == true：就是墓碑对象，直接拿 d.Key；
		其内部
	*/
	key, err := cache.DeletionHandlingMetaNamespaceKeyFunc(obj)
	if err != nil {
		slog.Error("generate pod key failed", "error", err)
		return
	}
	c.queue.Add(key) // 将待消费的key放入工作队列
}

// 删除本地故障记录，同时清除限速器中的失败次数
func (c *Controller) clearState(key string) {
	c.queue.Forget(key)

	if _, loaded := c.states.LoadAndDelete(key); loaded {
		slog.Info("fault state cleared", "key", key)
	}
}

// 诊断完成后进入冷却阶段，从完成时间开始计算冷却期
func (c *Controller) finishFault(
	key string,
	current fault,
	mode string,
) {
	c.queue.Forget(key)

	c.states.Store(key, faultState{
		fault: current, // 当前故障类型
		mode:  mode,
		until: time.Now().Add(cooldownPeriod),
	})
}

// 失败时执行有上限的指数退避
func (c *Controller) retryFault(
	key string,
	current fault,
	err error,
) {
	// 当前key已被限速重新入队的次数，NumRequeues查询当前key的重试次数
	retries := c.queue.NumRequeues(key)

	// 重试次数到达上限
	if retries >= maxRetries {
		c.finishFault(key, current, "exhausted")
		slog.Error("diagnosis retries exhausted",
			"key", key,
			"uid", current.uid,
			"container", current.container,
			"group", current.group,
			"retries", retries,
			"cooldown", cooldownPeriod,
			"error", err,
		)
		return
	}
	// When 计算等待时间，并将该key的失败计数+1
	delay := c.limiter.When(key)

	c.states.Store(key, faultState{
		fault: current,
		mode:  "retry",
		until: time.Now().Add(delay),
	})

	// 等价于展开 AddRateLimited 内部的两步
	// When(计算规避时间，重试次数+1)
	// +
	//  AddAfter，安排延迟入队
	c.queue.AddAfter(key, delay)

	slog.Warn("diagnosis retry scheduled",
		"key", key,
		"uid", current.uid,
		"container", current.container,
		"group", current.group,
		"retry", retries+1,
		"delay", delay,
		"error", err,
	)
}

// 可选的通用 JSON Webhook。
func (c *Controller) sendWebhook(
	parent context.Context,
	pod *corev1.Pod,
	container string,
	group string,
	reason string,
	d diagnosis,
) error {
	ctx, cancel := context.WithTimeout(parent, webhookTimeout)
	defer cancel()

	payload := map[string]any{
		"namespace":  pod.Namespace,
		"pod":        pod.Name,
		"uid":        pod.UID,
		"container":  container,
		"group":      group,
		"reason":     reason,
		"root_cause": d.RootCause,
		"evidence":   d.Evidence,
		"next_check": d.NextCheck,
		"timestamp":  time.Now().UTC(),
	}

	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal webhook: %w", err)
	}

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		c.webhook,
		bytes.NewReader(data),
	)
	if err != nil {
		return fmt.Errorf("create webhook request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("send webhook: %w", err)
	}
	defer resp.Body.Close()

	// 排空少量响应体，便于 Go 的 http.Transport 复用长连接。
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("webhook HTTP %d", resp.StatusCode)
	}

	return nil
}

// 每一个worker 协程里的处理函数
// 获取Pod Key 获取完整的Pod对象，执行诊断，处理重试
// 返回 true 表示 Worker 继续运行
// 返回 false 表示 Worker 退出
func (c *Controller) processNextItem(
	ctx context.Context,
	workerID int,
) bool {
	key, shutdown := c.queue.Get()

	// 队列已关闭且没有待获取的任务，退出 Worker
	if shutdown {
		return false
	}

	// 无论本次处理成功还是失败
	// 函数退出时都通知队列本次处理已经结束
	defer c.queue.Done(key) // 各个return之后会执行这个，结束本次任务的处理

	// 程序已经收到退出信号
	// 清除重试记录并退出 Worker
	if ctx.Err() != nil {
		c.queue.Forget(key)
		return false
	}

	c.syncPod(ctx, key, workerID)
	return ctx.Err() == nil

	// 根据 Key 执行具体的 Pod 诊断逻辑
	// if err := c.syncPod(ctx, key, workerID); err != nil {
	// 	// 如果诊断过程中程序被取消
	// 	// 放弃重试，退出 Worker
	// 	if ctx.Err() != nil {
	// 		c.queue.Forget(key)
	// 		return false
	// 	}
	// 	// 记录任务处理失败的信息和当前重试次数
	// 	slog.Error("process pod failed",
	// 		"key", key,
	// 		"retries", c.queue.NumRequeues(key),
	// 		"error", err,
	// 	)

	// 	// 根据限速策略安排延迟重试,重新加入队列
	// 	c.queue.AddRateLimited(key)
	// 	// 当前 Worker 继续处理其他任务
	// 	return true
	// }

	// // 诊断成功，清除该 Key 的重试记录
	// c.queue.Forget(key)
	// // 继续获取下一个任务
	// return true
}

// syncPod 根据 Pod Key 获取缓存中的 Pod 对象，
// 检查 Pod 是否存在异常，并记录异常信息。
func (c *Controller) syncPod(
	ctx context.Context,
	key string,
	workerID int,
) {
	// 检查程序是否已收到退出信号
	if err := ctx.Err(); err != nil {
		// 如果中途退出
		return
	}
	// 根据 namespace/name 从 Indexer 本地缓存中获取 Pod 对象
	obj, exists, err := c.indexer.GetByKey(key)
	if err != nil {
		slog.Error("read pod cache failed", "key", key, "error", err)
		return
	}
	// Pod 可能在任务排队期间已被删除，缓存中已无该pod。  如果是墓碑对象的key，则indexer中是不存在该obj的，在state中删除
	if !exists {
		c.clearState(key)
		return
	}
	// 类型断言，将缓存中的通用对象转换为 Pod 类型
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		slog.Error("unexpected cached object",
			"key", key,
			"type", fmt.Sprintf("%T", obj),
		)
		return
	}
	// Pod正在被删除
	if pod.DeletionTimestamp != nil {
		c.clearState(key)
		return
	}

	// 加载旧状态
	now := time.Now()
	var previous faultState
	// load表示独立该pod的最新故障状态， value(any)代表取出的数据，found代表是否找到了这个key
	if value, found := c.states.Load(key); found {
		previous = value.(faultState) // 类型断言：我确定这里存储的是一个faultState的值，赋给previous
		// 同名重建的Pod不继承旧Pod的冷却记录
		if previous.uid != pod.UID {
			c.clearState(key)
			previous = faultState{} // 新Pod之前不应该有故障记录
		}
	}

	// 检查 Pod 的运行状态，获取异常原因
	reason, container, group := abnormalReason(pod)
	// 对比故障掌纹，命中冷却期则跳过
	current := fault{
		uid:       pod.UID,
		container: container,
		group:     group,
	}

	// 提前唤醒不会剩余退避时间，不增加失败次数
	if previous.mode == "retry" && now.Before(previous.until) &&
		(reason == "" || previous.fault == current) {
		c.queue.AddAfter(key, time.Until(previous.until))
	}

	if reason == "" {
		// 冷却未结束时暂不清理（防止短暂恢复又崩穿透冷却）；到期后再清。
		if previous.mode != "" && !now.Before(previous.until) {
			c.clearState(key) // 清理之前的故障记录
		}
		return
	}

	if previous.fault == current && now.Before(previous.until) {
		slog.Info("diagnosis skipped",
			"worker", workerID,
			"key", key,
			"uid", pod.UID,
			"container", container,
			"group", group,
			"reason", reason,
			"mode", previous.mode,
			"remaining", previous.until.Sub(now).Round(time.Millisecond),
		)
		return
	}

	// 只有新故障或之前不是重试模式，才重置次数。即冷却结束
	if previous.fault != current || previous.mode != "retry" {
		c.queue.Forget(key)
		c.states.Delete(key)
	}

	slog.Warn("abnormal pod detected",
		"worker", workerID,
		"key", key,
		"uid", string(pod.UID),
		"phase", string(pod.Status.Phase),
		"reason", reason,
		"container", container,
		"group", group,
		"attempt", c.queue.NumRequeues(key)+1,
	)

	// 未启用大模型时，继续使用Day2采集信息
	if c.llm == nil {
		// 采集 Pod 状态、Events 和 Logs。
		c.collectEvidence(ctx, pod, container)
		if ctx.Err() == nil {
			c.finishFault(key, current, "cooldown")
		}
		return
	}

	// 启用大模型后，由模型按需调用采集工具
	d, err := c.diagnose(ctx, pod, container, reason)
	if ctx.Err() != nil {
		// 进程正在退出（如收到 Ctrl+C / SIGTERM），本次诊断被主动取消而非故障失败，清除重试计数后退出。
		c.queue.Forget(key)
		return
	}

	if err != nil {
		// 诊断失败：未达上限则计算指数退避时间、失败计数+1并延迟入队；达到上限则清零计数并进入冷却。
		c.retryFault(key, current, err)
		return
	}

	// 本轮故障检测结束，保存故障信息
	c.finishFault(key, current, "cooldown")

	slog.Info("diagnosis complete",
		"worker", workerID,
		"key", key,
		"uid", pod.UID,
		"root_cause", d.RootCause,
		"evidence", d.Evidence,
		"next_check", d.NextCheck,
		"cooldown", cooldownPeriod,
	)

	if c.webhook != "" {
		if err := c.sendWebhook(ctx, pod, container, group, reason, d); err != nil {
			slog.Error("webhook failed", "key", key, "error", err)
		} else {
			slog.Info("webhook delivered", "key", key)
		}
	}
}

// abnormalReason 检查 Pod 及其 Init 容器和普通容器的运行状态，
// 识别容器启动失败、异常退出、OOMKilled、调度失败等异常。
// 返回第一个匹配到的异常原因，未检测到异常时返回空字符串。   归类的主要作用是防止本质属于同一类故障，状态周期性跳变
func abnormalReason(pod *corev1.Pod) (reason, container string, group string) {
	// 正在被正常删掉的 Pod 不算故障，直接返回 "" 跳过，同时剔除status中的信息
	if pod.DeletionTimestamp != nil {
		return "", "", ""
	}
	// 跳过已经成功执行完成的 Pod，例如正常结束的 Job
	if pod.Status.Phase == corev1.PodSucceeded {
		return "", "", ""
	}
	// 依次遍历 Init 容器和普通容器
	// 将 Init 容器和普通容器的状态分组，统一进行异常检查
	statusGroups := [][]corev1.ContainerStatus{
		pod.Status.InitContainerStatuses,
		pod.Status.ContainerStatuses,
	}

	for _, statuses := range statusGroups {
		for _, status := range statuses {
			// 1. 检查容器等待状态，识别镜像拉取、配置及启动异常
			if waiting := status.State.Waiting; waiting != nil {
				switch waiting.Reason {
				case "CrashLoopBackOff":
					last := status.LastTerminationState.Terminated
					if last != nil && last.Reason == "OOMKilled" {
						return status.Name + ": OOMKilled", status.Name, "OOMKilled"
					} else {
						return status.Name + ": " + waiting.Reason, status.Name, "ContainerCrash"
					}
				case "ImagePullBackOff", "ErrImagePull":
					return status.Name + ": " + waiting.Reason, status.Name, "ImagePull"
				case "CreateContainerConfigError",
					"CreateContainerError",
					"RunContainerError",
					"InvalidImageName":
					return status.Name + ": " + waiting.Reason, status.Name, waiting.Reason
				}
			}
			// 2. 检查容器当前的终止状态
			if terminated := status.State.Terminated; terminated != nil {
				// 检查容器是否因内存不足被终止
				if terminated.Reason == "OOMKilled" {
					return status.Name + ": OOMKilled", status.Name, "OOMKilled"
				}
				// 检查容器是否以非零退出码结束
				if terminated.ExitCode != 0 {
					return fmt.Sprintf(
						"%s: %s (exit=%d)",
						status.Name,
						terminated.Reason,
						terminated.ExitCode,
					), status.Name, "ContainerCrash"
				}
			}
			// 3. 检查容器上一次的终止状态
			// 识别上一次因 OOMKilled 退出且当前仍未就绪的容器
			if last := status.LastTerminationState.Terminated; last != nil {
				if last.Reason == "OOMKilled" && !status.Ready {
					return status.Name + ": OOMKilled", status.Name, "OOMKilled"
				}
			}
		}
	}
	// 4. 检查 Pod 调度状态，判断是否因资源不足、
	// 节点选择条件或污点等原因导致无法调度
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodScheduled &&
			condition.Status == corev1.ConditionFalse &&
			condition.Reason == "Unschedulable" {
			return "Unschedulable", "", "Unschedulable"
		}
	}
	// 5. 检查 Pod 整体运行阶段，兜底处理其他 Pod 失败情况
	if pod.Status.Phase == corev1.PodFailed {
		if pod.Status.Reason != "" {
			return pod.Status.Reason, "", pod.Status.Reason
		}
		return "PodFailed", "", "PodFailed"
	}
	// 未匹配到上述异常，跳过本次告警
	return "", "", ""
}
