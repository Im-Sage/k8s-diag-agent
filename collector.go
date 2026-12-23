package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
)

// 只负责现场数据采集

const (
	maxSummaryBytes = 4 * 1024
	maxEventsBytes  = 4 * 1024
	maxEvents       = 10
	maxLogBytes     = 16 * 1024
	logTailLines    = 100
	collectTimeout  = 5 * time.Second
)

// podSummary 从 Informer 缓存中的 Pod 对象提取状态摘要。
// 只读访问，不修改 Pod，也不产生 API 请求。
func podSummary(pod *corev1.Pod) string {
	var b strings.Builder

	// 仅读取缓存对象中的直接 Controller OwnerReference，不推测上级控制器。
	ownerKind, ownerName := "none", "none"
	if owner := metav1.GetControllerOf(pod); owner != nil {
		ownerKind, ownerName = owner.Kind, owner.Name
	}

	fmt.Fprintf(&b,
		"pod=%s/%s\nuid=%s\nresourceVersion=%s\ncontrollerKind=%s\ncontrollerName=%s\n"+
			"phase=%s\nnode=%s\npodIP=%s\nreason=%s\nmessage=%s\n",
		pod.Namespace, pod.Name, pod.UID, pod.ResourceVersion, ownerKind, ownerName,
		pod.Status.Phase, pod.Spec.NodeName, pod.Status.PodIP, pod.Status.Reason, pod.Status.Message,
	)

	// 状态检查表
	for _, condition := range pod.Status.Conditions {
		fmt.Fprintf(&b, "condition=%s status=%s reason=%s message=%s\n",
			condition.Type, condition.Status, condition.Reason, condition.Message)
	}
	// Spec 描述期望状态，即使容器尚未启动也能获取镜像信息。
	for _, containers := range [][]corev1.Container{pod.Spec.InitContainers, pod.Spec.Containers} {
		for _, container := range containers {
			fmt.Fprintf(&b, "container=%s image=%s memoryLimit=%s\n",
				container.Name, container.Image, container.Resources.Limits.Memory().String())
		}
	}
	// Status 描述容器当前实际运行状态。
	for _, statuses := range [][]corev1.ContainerStatus{pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses} {
		for _, status := range statuses {
			fmt.Fprintf(&b, "container=%s ready=%t restartCount=%d\n", status.Name, status.Ready, status.RestartCount)
			fmt.Fprintf(&b, "  current: %s\n", describeContainerState(status.State))
			fmt.Fprintf(&b, "  previous: %s\n", describeContainerState(status.LastTerminationState))
		}
	}
	return clipText(b.String(), maxSummaryBytes)
}

// describeContainerState 将容器状态转换为可读文本。
func describeContainerState(state corev1.ContainerState) string {
	switch {
	case state.Waiting != nil:
		return fmt.Sprintf("Waiting reason=%s message=%s", state.Waiting.Reason, state.Waiting.Message)
	case state.Running != nil:
		return fmt.Sprintf("Running startedAt=%s", state.Running.StartedAt.Time.Format(time.RFC3339))
	case state.Terminated != nil:
		return fmt.Sprintf("Terminated reason=%s exitCode=%d signal=%d message=%s",
			state.Terminated.Reason, state.Terminated.ExitCode, state.Terminated.Signal, state.Terminated.Message)
	default:
		return "Unknown"
	}
}

// podEvents 通过 Clientset 查询与指定 Pod UID 关联的 Events。
// 对应命令：kubectl describe pod <podName> -n <namespace>
func (c *Controller) podEvents(ctx context.Context, pod *corev1.Pod) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, collectTimeout)
	defer cancel()

	selector := fields.Set{"involvedObject.kind": "Pod", "involvedObject.uid": string(pod.UID)}.AsSelector().String()
	options := metav1.ListOptions{FieldSelector: selector, Limit: 100}

	recent := make([]corev1.Event, 0, maxEvents)
	total := 0
	// 分页查询，每次仅保留时间最新的 maxEvents 条记录。
	for {
		// 限定在当前 Pod 命名空间内查询，避免全集群扫描。
		result, err := c.client.CoreV1().Events(pod.Namespace).List(ctx, options)
		if err != nil {
			return "", fmt.Errorf("list pod events: %w", err)
		}

		total += len(result.Items)
		recent = append(recent, result.Items...)
		sort.SliceStable(recent, func(i, j int) bool {
			return eventTime(recent[i]).After(eventTime(recent[j]))
		})
		if len(recent) > maxEvents {
			clear(recent[maxEvents:])
			recent = recent[:maxEvents]
		}
		if result.Continue == "" {
			break
		}
		options.Continue = result.Continue
	}

	if len(recent) == 0 {
		return "no related events found", nil
	}

	var b strings.Builder
	fmt.Fprintf(&b, "showing %d of %d events\n", len(recent), total)
	for _, event := range recent {
		count := event.Count
		if event.Series != nil {
			count = event.Series.Count
		}
		if count < 1 {
			count = 1
		}
		fmt.Fprintf(&b, "%s type=%s reason=%s count=%d message=%s\n",
			eventTime(event).UTC().Format(time.RFC3339), event.Type, event.Reason, count, event.Message)
	}
	return clipText(b.String(), maxEventsBytes), nil
}

// eventTime 优先使用事件最近一次发生的时间。
func eventTime(event corev1.Event) time.Time {
	if event.Series != nil && !event.Series.LastObservedTime.IsZero() {
		return event.Series.LastObservedTime.Time
	}
	if !event.LastTimestamp.IsZero() {
		return event.LastTimestamp.Time
	}
	if !event.EventTime.IsZero() {
		return event.EventTime.Time
	}
	return event.CreationTimestamp.Time
}

// podLogs 读取指定容器当前或上一次运行的末尾日志。
// 对应命令：kubectl logs <pod-name> -c <container-name> -n <namespace> [--previous]
func (c *Controller) podLogs(ctx context.Context, pod *corev1.Pod, container string, previous bool) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, collectTimeout)
	defer cancel()

	if container == "" {
		return "", fmt.Errorf("container name is required")
	}

	tailLines := int64(logTailLines)
	// GetLogs 只能按 namespace 和 pod.Name 查询，不支持 UID 过滤。
	// 若诊断途中原 Pod 被删除并重建同名新 Pod，读取后需复核 UID，避免把新旧 Pod 证据混交给模型。
	request := c.client.CoreV1().Pods(pod.Namespace).GetLogs(pod.Name, &corev1.PodLogOptions{
		Container:  container,
		Previous:   previous,
		TailLines:  &tailLines,
		Timestamps: true,
		Follow:     false,
	})

	stream, err := request.Stream(ctx)
	if err != nil {
		return "", fmt.Errorf("open container log stream: %w", err)
	}
	defer stream.Close()

	// 固定大小读取缓冲区，只保留日志流末尾 maxLogBytes 字节。
	chunk := make([]byte, 4096)
	tail := make([]byte, 0, maxLogBytes+len(chunk))
	truncated := false
	for {
		n, readErr := stream.Read(chunk)
		if n > 0 {
			tail = append(tail, chunk[:n]...)
			if extra := len(tail) - maxLogBytes; extra > 0 {
				copy(tail, tail[extra:])
				tail = tail[:maxLogBytes]
				truncated = true
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return "", fmt.Errorf("read container logs: %w", readErr)
		}
	}

	current, err := c.client.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("verify pod identity: %w", err)
	}
	if current.UID != pod.UID {
		return "", fmt.Errorf("pod UID changed during log collection")
	}

	if truncated {
		const marker = "[earlier logs truncated]\n"
		tail = tail[len(marker):]
		return marker + strings.ToValidUTF8(string(tail), "?"), nil
	}
	return strings.ToValidUTF8(string(tail), "?"), nil
}

// collectEvidence 串行采集三个工具的结果，单项采集失败不阻止其他证据获取。
func (c *Controller) collectEvidence(ctx context.Context, pod *corev1.Pod, container string) {
	log := slog.With("key", pod.Namespace+"/"+pod.Name)
	log.Info("pod summary", "content", podSummary(pod))

	events, err := c.podEvents(ctx, pod)
	if err != nil {
		log.Warn("collect events failed", "error", err)
	} else {
		log.Info("pod events", "content", events)
	}

	// 调度失败等 Pod 级异常可能没有明确的故障容器。
	if container == "" || ctx.Err() != nil {
		return
	}
	c.collectContainerLogs(ctx, pod, container, false)

	// 容器发生过重启或存在上一次终止记录时，再尝试获取 Previous 日志。
	for _, statuses := range [][]corev1.ContainerStatus{pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses} {
		for _, status := range statuses {
			if status.Name == container {
				if ctx.Err() == nil && (status.RestartCount > 0 || status.LastTerminationState.Terminated != nil) {
					c.collectContainerLogs(ctx, pod, container, true)
				}
				return
			}
		}
	}
}

// collectContainerLogs 查询日志并输出采集结果。
func (c *Controller) collectContainerLogs(ctx context.Context, pod *corev1.Pod, container string, previous bool) {
	log := slog.With("key", pod.Namespace+"/"+pod.Name, "container", container, "previous", previous)
	content, err := c.podLogs(ctx, pod, container, previous)
	if err != nil {
		log.Warn("collect logs failed", "error", err)
		return
	}
	log.Info("pod logs", "content", content)
}

// clipText 限制文本输出字节数，并保证结果是合法 UTF-8。
func clipText(content string, limit int) string {
	const marker = "\n[output truncated]"
	if limit <= 0 {
		return ""
	}
	if len(content) > limit {
		if limit <= len(marker) {
			return marker[:limit]
		}
		content = content[:limit-len(marker)] + marker
	}
	return strings.ToValidUTF8(content, "?")
}
