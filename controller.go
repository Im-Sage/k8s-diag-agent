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
	fault           // 这个 key 最近在处理哪个故障
	mode  string    // 当前处于 cooldown / retry / exhausted
	until time.Time // 冷却或退避什么时候结束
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

func newController(client kubernetes.Interface, indexer cache.Indexer, llm *llmClient) (*Controller, error) {
	webhook := strings.TrimSpace(os.Getenv("DIAG_WEBHOOK_URL"))
	if webhook != "" {
		u, err := url.Parse(webhook)
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.Fragment != "" {
			return nil, fmt.Errorf("invalid DIAG_WEBHOOK_URL")
		}
	}

	limiter := workqueue.NewTypedItemExponentialFailureRateLimiter[string](retryBaseDelay, retryMaxDelay)
	return &Controller{
		client:  client,
		indexer: indexer,
		llm:     llm,
		limiter: limiter,
		queue:   workqueue.NewTypedRateLimitingQueue(limiter),
		webhook: webhook,
	}, nil
}

func runController(ctx context.Context, client kubernetes.Interface, namespace string, workers int) error {
	// 启动llm
	llm, err := loadLLM()
	if err != nil {
		return err
	}
	if llm != nil {
		slog.Info("tool calling enabled", "model", llm.model, "timeout", diagnosisTimeout)
	} else {
		slog.Info("tool calling disabled, using evidence collector only")
	}

	factory := informers.NewSharedInformerFactoryWithOptions(client, 0, informers.WithNamespace(namespace))
	// 得到一个专门负责监听Pod的Informer
	informer := factory.Core().V1().Pods().Informer()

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
	registration, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    c.enqueue, // 收到Pod新增事件时调用c.enqueue(obj)
		UpdateFunc: func(_, newObj any) { c.enqueue(newObj) },
		DeleteFunc: c.enqueue, // 删除事件也入队，断联时可能收到 DeletedFinalStateUnknown
	})
	if err != nil {
		return fmt.Errorf("register event handler: %w", err)
	}

	// 启动Informer
	factory.Start(ctx.Done())
	defer factory.Shutdown()

	// 等待缓存同步完成
	if !cache.WaitForCacheSync(ctx.Done(), informer.HasSynced, registration.HasSynced) {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("informer cache sync failed")
	}
	slog.Info("informer cache synced", "cached_pods", len(c.indexer.List()))

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			slog.Info("worker started", "worker", workerID)
			for ctx.Err() == nil {
				if !c.processNextItem(ctx, workerID) {
					break
				}
			}
			slog.Info("worker stopped", "worker", workerID)
		}(i + 1)
	}

	// 阻塞等待退出信号（SIGINT / SIGTERM），关闭队列并等待所有 Worker 退出。
	<-ctx.Done()
	slog.Info("shutdown signal received")
	c.queue.ShutDown()
	wg.Wait()
	return nil
}

// enqueue 接收 Pod 新增、更新、删除及墓碑对象，提取资源 Key 并放入工作队列。
// 墓碑对象（DeletedFinalStateUnknown）表示资源已删除但 Informer 未收到常规删除事件。
func (c *Controller) enqueue(obj interface{}) {
	key, err := cache.DeletionHandlingMetaNamespaceKeyFunc(obj)
	if err != nil {
		slog.Error("generate pod key failed", "error", err)
		return
	}
	c.queue.Add(key)
}

// 删除本地故障记录，同时清除限速器中的失败次数
func (c *Controller) clearState(key string) {
	c.queue.Forget(key)
	if _, loaded := c.states.LoadAndDelete(key); loaded {
		slog.Info("fault state cleared", "key", key)
	}
}

// 诊断完成后进入冷却阶段，从完成时间开始计算冷却期
func (c *Controller) finishFault(key string, current fault, mode string) {
	c.queue.Forget(key)
	c.states.Store(key, faultState{fault: current, mode: mode, until: time.Now().Add(cooldownPeriod)})
}

// 失败时执行有上限的指数退避
func (c *Controller) retryFault(key string, current fault, err error) {
	log := slog.With("key", key, "uid", current.uid, "container", current.container, "group", current.group)
	// 当前key已被限速重新入队的次数
	retries := c.queue.NumRequeues(key)
	if retries >= maxRetries {
		c.finishFault(key, current, "exhausted")
		log.Error("diagnosis retries exhausted", "retries", retries, "cooldown", cooldownPeriod, "error", err)
		return
	}

	// 等价于展开 AddRateLimited：When(计算退避时间，失败计数+1) + AddAfter(延迟入队)
	delay := c.limiter.When(key)
	c.states.Store(key, faultState{fault: current, mode: "retry", until: time.Now().Add(delay)})
	c.queue.AddAfter(key, delay)
	log.Warn("diagnosis retry scheduled", "retry", retries+1, "delay", delay, "error", err)
}

// 可选的通用 JSON Webhook。
func (c *Controller) sendWebhook(parent context.Context, pod *corev1.Pod, container, group, reason string, d diagnosis) error {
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

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.webhook, bytes.NewReader(data))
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

// processNextItem 消费一个队列任务并执行诊断，返回 true 表示 Worker 继续运行，false 表示退出。
func (c *Controller) processNextItem(ctx context.Context, workerID int) bool {
	key, shutdown := c.queue.Get()
	if shutdown {
		return false
	}
	// 无论本次处理成功还是失败，退出时都通知队列本次处理已结束
	defer c.queue.Done(key)

	// 收到退出信号时清除重试记录并退出 Worker
	if ctx.Err() != nil {
		c.queue.Forget(key)
		return false
	}
	c.syncPod(ctx, key, workerID)
	return ctx.Err() == nil
}

// syncPod 根据 Pod Key 获取缓存中的 Pod 对象，检查异常并执行诊断或冷却/退避控制。
func (c *Controller) syncPod(ctx context.Context, key string, workerID int) {
	if ctx.Err() != nil {
		return
	}
	// 根据 namespace/name 从 Indexer 本地缓存中获取 Pod 对象
	obj, exists, err := c.indexer.GetByKey(key)
	if err != nil {
		slog.Error("read pod cache failed", "key", key, "error", err)
		return
	}
	// Pod 在排队期间已被删除（或仅收到墓碑对象），缓存中已无该 Pod，清理状态。
	if !exists {
		c.clearState(key)
		return
	}
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		slog.Error("unexpected cached object", "key", key, "type", fmt.Sprintf("%T", obj))
		return
	}
	// Pod 正在被删除
	if pod.DeletionTimestamp != nil {
		c.clearState(key)
		return
	}

	now := time.Now()
	var previous faultState
	if value, found := c.states.Load(key); found {
		previous = value.(faultState)
		// 同名重建的 Pod 不继承旧 Pod 的冷却记录
		if previous.uid != pod.UID {
			c.clearState(key)
			previous = faultState{}
		}
	}

	// 检查 Pod 的运行状态，构造故障指纹
	reason, container, group := abnormalReason(pod)
	current := fault{uid: pod.UID, container: container, group: group}

	// 提前唤醒时补回剩余退避时间，不增加失败次数，防止旧延迟任务吞掉新重试
	if previous.mode == "retry" && now.Before(previous.until) && (reason == "" || previous.fault == current) {
		c.queue.AddAfter(key, time.Until(previous.until))
	}
	if reason == "" {
		// 冷却未结束时暂不清理（防止短暂恢复又崩穿透冷却）；到期后再清。
		if previous.mode != "" && !now.Before(previous.until) {
			c.clearState(key)
		}
		return
	}

	log := slog.With("worker", workerID, "key", key, "uid", pod.UID)
	if previous.fault == current && now.Before(previous.until) {
		log.Info("diagnosis skipped",
			"container", container,
			"group", group,
			"reason", reason,
			"mode", previous.mode,
			"remaining", previous.until.Sub(now).Round(time.Millisecond),
		)
		return
	}

	// 只有新故障或之前不是重试模式（如冷却结束），才重置次数
	if previous.fault != current || previous.mode != "retry" {
		c.queue.Forget(key)
		c.states.Delete(key)
	}

	log.Warn("abnormal pod detected",
		"phase", string(pod.Status.Phase),
		"reason", reason,
		"container", container,
		"group", group,
		"attempt", c.queue.NumRequeues(key)+1,
	)

	// 未启用大模型时，继续使用仅证据采集模式
	if c.llm == nil {
		c.collectEvidence(ctx, pod, container)
		if ctx.Err() == nil {
			c.finishFault(key, current, "cooldown")
		}
		return
	}

	// 启用大模型后，由模型按需调用只读采集工具
	d, err := c.diagnose(ctx, pod, container, reason)
	if ctx.Err() != nil {
		// 进程退出导致的取消不计为故障失败，清除重试计数后退出
		c.queue.Forget(key)
		return
	}
	if err != nil {
		c.retryFault(key, current, err)
		return
	}

	c.finishFault(key, current, "cooldown")
	log.Info("diagnosis complete",
		"root_cause", d.RootCause,
		"evidence", d.Evidence,
		"next_check", d.NextCheck,
		"cooldown", cooldownPeriod,
	)

	if c.webhook != "" {
		if err := c.sendWebhook(ctx, pod, container, group, reason, d); err != nil {
			log.Error("webhook failed", "error", err)
		} else {
			log.Info("webhook delivered")
		}
	}
}

// abnormalReason 检查 Init 容器和普通容器的状态、调度状态及 Pod 阶段。
// 返回首个匹配的异常及统一故障分类，归类可避免同一故障状态跳变时穿透冷却。
func abnormalReason(pod *corev1.Pod) (reason, container, group string) {
	if pod.DeletionTimestamp != nil || pod.Status.Phase == corev1.PodSucceeded {
		return "", "", ""
	}
	statusGroups := [][]corev1.ContainerStatus{pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses}
	for _, statuses := range statusGroups {
		for _, status := range statuses {
			// 1. 等待状态：识别镜像拉取、配置及启动异常
			if waiting := status.State.Waiting; waiting != nil {
				switch waiting.Reason {
				case "CrashLoopBackOff":
					if last := status.LastTerminationState.Terminated; last != nil && last.Reason == "OOMKilled" {
						return status.Name + ": OOMKilled", status.Name, "OOMKilled"
					}
					return status.Name + ": " + waiting.Reason, status.Name, "ContainerCrash"
				case "ImagePullBackOff", "ErrImagePull":
					return status.Name + ": " + waiting.Reason, status.Name, "ImagePull"
				case "CreateContainerConfigError", "CreateContainerError", "RunContainerError", "InvalidImageName":
					return status.Name + ": " + waiting.Reason, status.Name, waiting.Reason
				}
			}
			// 2. 当前终止状态：OOMKilled 或非零退出码
			if terminated := status.State.Terminated; terminated != nil {
				if terminated.Reason == "OOMKilled" {
					return status.Name + ": OOMKilled", status.Name, "OOMKilled"
				}
				if terminated.ExitCode != 0 {
					return fmt.Sprintf("%s: %s (exit=%d)", status.Name, terminated.Reason, terminated.ExitCode), status.Name, "ContainerCrash"
				}
			}
			// 3. 上一次终止状态：因 OOMKilled 退出且当前仍未就绪
			if last := status.LastTerminationState.Terminated; last != nil && last.Reason == "OOMKilled" && !status.Ready {
				return status.Name + ": OOMKilled", status.Name, "OOMKilled"
			}
		}
	}
	// 4. 调度异常：资源不足、节点选择条件或污点等
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodScheduled && condition.Status == corev1.ConditionFalse && condition.Reason == "Unschedulable" {
			return "Unschedulable", "", "Unschedulable"
		}
	}
	// 5. Pod 阶段兜底处理
	if pod.Status.Phase == corev1.PodFailed {
		if pod.Status.Reason != "" {
			return pod.Status.Reason, "", pod.Status.Reason
		}
		return "PodFailed", "", "PodFailed"
	}
	return "", "", ""
}
