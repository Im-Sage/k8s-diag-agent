package main

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
)

type Controller struct {
	llm     *llmClient
	client  kubernetes.Interface
	indexer cache.Indexer
	queue   workqueue.TypedRateLimitingInterface[string]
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
		client,
		0,
		informers.WithNamespace(namespace), // 负责监听的命名空间范围
	)

	// 得到一个专门负责监听Pod的Inform
	informer := factory.Core().V1().Pods().Informer()

	c := &Controller{
		llm:    llm,
		client: client,
		// Controller和Worker负责使用缓存，Informer负责写入和更新缓存
		indexer: informer.GetIndexer(),
		queue: workqueue.NewTypedRateLimitingQueue(
			workqueue.DefaultTypedControllerRateLimiter[string](),
		),
	}
	defer c.queue.ShutDown()

	// 注册事件处理函数，告诉Informer，收到Pod变化时应该调用哪个函数
	registration, err := informer.AddEventHandler(
		cache.ResourceEventHandlerFuncs{
			AddFunc: c.enqueue, // 收到Pod新增事件时调用c.enqueue(obj)
			UpdateFunc: func(oldObj, newObj interface{}) {
				c.enqueue(newObj)
			},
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
func (c *Controller) enqueue(obj interface{}) {
	key, err := cache.MetaNamespaceKeyFunc(obj)
	if err != nil {
		slog.Error("generate pod key failed", "error", err)
		return
	}
	c.queue.Add(key) // 将待消费的key放入工作队列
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

	// 根据 Key 执行具体的 Pod 诊断逻辑
	if err := c.syncPod(ctx, key, workerID); err != nil {
		// 如果诊断过程中程序被取消
		// 放弃重试，退出 Worker
		if ctx.Err() != nil {
			c.queue.Forget(key)
			return false
		}
		// 记录任务处理失败的信息和当前重试次数
		slog.Error("process pod failed",
			"key", key,
			"retries", c.queue.NumRequeues(key),
			"error", err,
		)

		// 根据限速策略安排延迟重试,重新加入队列
		c.queue.AddRateLimited(key)
		// 当前 Worker 继续处理其他任务
		return true
	}

	// 诊断成功，清除该 Key 的重试记录
	c.queue.Forget(key)
	// 继续获取下一个任务
	return true
}

// syncPod 根据 Pod Key 获取缓存中的 Pod 对象，
// 检查 Pod 是否存在异常，并记录异常信息。
func (c *Controller) syncPod(
	ctx context.Context,
	key string,
	workerID int,
) error {
	// 检查程序是否已收到退出信号
	if err := ctx.Err(); err != nil {
		// 如果中途退出
		return err
	}
	// 根据 namespace/name 从 Indexer 本地缓存中获取 Pod 对象
	obj, exists, err := c.indexer.GetByKey(key)
	if err != nil {
		return fmt.Errorf("get pod from cache: %w", err)
	}
	// Pod 可能在任务排队期间已被删除，无需继续处理
	if !exists {
		return nil
	}
	// 类型断言，将缓存中的通用对象转换为 Pod 类型
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return fmt.Errorf("unexpected cached object: %T", obj)
	}
	// 检查 Pod 的运行状态，获取异常原因
	reason, container := abnormalReason(pod)
	if reason == "" {
		return nil
	}
	slog.Warn("abnormal pod detected",
		"worker", workerID,
		"key", key,
		"uid", string(pod.UID),
		"phase", string(pod.Status.Phase),
		"reason", reason,
		"container", container,
	)

	// 未启用大模型时，继续使用Day2采集信息
	if c.llm == nil {
		// 采集 Pod 状态、Events 和 Logs。
		c.collectEvidence(ctx, pod, container)
		return ctx.Err()
	}

	// 启用大模型后，由模型按需调用采集工具
	d, err := c.diagnose(ctx, pod, container, reason)
	if ctx.Err() != nil {
		return ctx.Err()
	}

	if err != nil {
		slog.Error("diagnosis failed",
			"worker", workerID,
			"key", key,
			"uid", pod.UID,
			"error", err,
		)

		// 当前 Workqueue 尚未设置最大重试次数。
		// 模型调用失败暂不主动触发队列重试。
		return nil
	}

	slog.Info("diagnosis complete",
		"worker", workerID,
		"key", key,
		"uid", pod.UID,
		"root_cause", d.RootCause,
		"evidence", d.Evidence,
		"next_check", d.NextCheck,
	)

	return nil
}

// abnormalReason 检查 Pod 及其 Init 容器和普通容器的运行状态，
// 识别容器启动失败、异常退出、OOMKilled、调度失败等异常。
// 返回第一个匹配到的异常原因，未检测到异常时返回空字符串。
func abnormalReason(pod *corev1.Pod) (reason, container string) {
	// 正在被正常删掉的 Pod 不算故障，直接返回 "" 跳过
	if pod.DeletionTimestamp != nil {
		return "", ""
	}
	// 跳过已经成功执行完成的 Pod，例如正常结束的 Job
	if pod.Status.Phase == corev1.PodSucceeded {
		return "", ""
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
				case "CrashLoopBackOff",
					"ImagePullBackOff",
					"ErrImagePull",
					"CreateContainerConfigError",
					"CreateContainerError",
					"RunContainerError",
					"InvalidImageName":

					return status.Name + ": " + waiting.Reason, status.Name
				}
			}
			// 2. 检查容器当前的终止状态
			if terminated := status.State.Terminated; terminated != nil {
				// 检查容器是否因内存不足被终止
				if terminated.Reason == "OOMKilled" {
					return status.Name + ": OOMKilled", status.Name
				}
				// 检查容器是否以非零退出码结束
				if terminated.ExitCode != 0 {
					return fmt.Sprintf(
						"%s: %s (exit=%d)",
						status.Name,
						terminated.Reason,
						terminated.ExitCode,
					), status.Name
				}
			}
			// 3. 检查容器上一次的终止状态
			// 识别上一次因 OOMKilled 退出且当前仍未就绪的容器
			if last := status.LastTerminationState.Terminated; last != nil {
				if last.Reason == "OOMKilled" && !status.Ready {
					return status.Name + ": OOMKilled", status.Name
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
			return "Unschedulable", ""
		}
	}
	// 5. 检查 Pod 整体运行阶段，兜底处理其他 Pod 失败情况
	if pod.Status.Phase == corev1.PodFailed {
		if pod.Status.Reason != "" {
			return pod.Status.Reason, ""
		}
		return "PodFailed", ""
	}
	// 未匹配到上述异常，跳过本次告警
	return "", ""
}
