package main

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
)

// TestAbnormalReason 验证容器异常及统一故障分类。
func TestAbnormalReason(t *testing.T) {
	waiting := func(reason string) corev1.ContainerState {
		return corev1.ContainerState{
			Waiting: &corev1.ContainerStateWaiting{
				Reason: reason,
			},
		}
	}

	terminated := func(reason string, code int32) corev1.ContainerState {
		return corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{
				Reason:   reason,
				ExitCode: code,
			},
		}
	}

	empty := corev1.ContainerState{}

	tests := []struct {
		name      string
		state     corev1.ContainerState
		last      corev1.ContainerState
		wantGroup string
	}{
		{"normal", empty, empty, ""},
		{"exit zero", terminated("Completed", 0), empty, ""},
		{"exit nonzero", terminated("Error", 3), empty, "ContainerCrash"},
		{"crash loop", waiting("CrashLoopBackOff"), empty, "ContainerCrash"},
		{"oom", terminated("OOMKilled", 137), empty, "OOMKilled"},
		{
			"oom before crash loop",
			waiting("CrashLoopBackOff"),
			terminated("OOMKilled", 137),
			"OOMKilled",
		},
		{"image pull", waiting("ErrImagePull"), empty, "ImagePull"},
		{"image backoff", waiting("ImagePullBackOff"), empty, "ImagePull"},
		{
			"config error",
			waiting("CreateContainerConfigError"),
			empty,
			"CreateContainerConfigError",
		},
		{"creating", waiting("ContainerCreating"), empty, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pod := &corev1.Pod{
				Status: corev1.PodStatus{
					Phase: corev1.PodRunning,
					ContainerStatuses: []corev1.ContainerStatus{
						{
							Name:                 "app",
							State:                tt.state,
							LastTerminationState: tt.last,
						},
					},
				},
			}

			reason, container, group := abnormalReason(pod)

			if group != tt.wantGroup {
				t.Fatalf("group=%q, want %q", group, tt.wantGroup)
			}

			if group != "" && (reason == "" || container != "app") {
				t.Fatalf("unexpected reason=%q container=%q", reason, container)
			}

			if group == "" && (reason != "" || container != "") {
				t.Fatal("normal pod returned abnormal information")
			}
		})
	}
}

// TestPodLevelFailure 验证 Pod 级异常及删除状态。
func TestPodLevelFailure(t *testing.T) {
	unscheduled := corev1.PodCondition{
		Type:   corev1.PodScheduled,
		Status: corev1.ConditionFalse,
		Reason: "Unschedulable",
	}

	now := metav1.Now()

	tests := []struct {
		name       string
		phase      corev1.PodPhase
		conditions []corev1.PodCondition
		deleting   *metav1.Time
		wantGroup  string
	}{
		{
			"unschedulable",
			corev1.PodPending,
			[]corev1.PodCondition{unscheduled},
			nil,
			"Unschedulable",
		},
		{"failed", corev1.PodFailed, nil, nil, "PodFailed"},
		{"succeeded", corev1.PodSucceeded, nil, nil, ""},
		{"deleting", corev1.PodFailed, nil, &now, ""},
		{"pending", corev1.PodPending, nil, nil, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					DeletionTimestamp: tt.deleting,
				},
				Status: corev1.PodStatus{
					Phase:      tt.phase,
					Conditions: tt.conditions,
				},
			}

			_, container, group := abnormalReason(pod)

			if group != tt.wantGroup || container != "" {
				t.Fatalf("group=%q container=%q", group, container)
			}
		})
	}
}

// 创建一个处于调度失败状态的 Pod、独立 Indexer 和 Fake Clientset。
func pendingController(t *testing.T) (*Controller, *fake.Clientset) {
	t.Helper()

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "cloudtask-dev",
			Name:      "test-pod",
			UID:       "uid-new",
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
			Conditions: []corev1.PodCondition{
				{
					Type:   corev1.PodScheduled,
					Status: corev1.ConditionFalse,
					Reason: "Unschedulable",
				},
			},
		},
	}

	event := &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-event",
			Namespace: pod.Namespace,
		},
		InvolvedObject: corev1.ObjectReference{
			Kind: "Pod",
			Name: pod.Name,
			UID:  pod.UID,
		},
		Reason:  "FailedScheduling",
		Message: "Insufficient memory",
	}

	client := fake.NewSimpleClientset(pod.DeepCopy(), event)

	indexer := cache.NewIndexer(
		cache.MetaNamespaceKeyFunc,
		cache.Indexers{},
	)

	if err := indexer.Add(pod); err != nil {
		t.Fatal(err)
	}

	c, err := newController(client, indexer, nil)
	if err != nil {
		t.Fatal(err)
	}

	return c, client
}

// TestCooldown 使用真实 syncPod 判断是否执行现场采集。
func TestCooldown(t *testing.T) {
	t.Setenv("DIAG_WEBHOOK_URL", "")

	tests := []struct {
		name        string
		uid         types.UID
		group       string
		mode        string
		remaining   time.Duration
		wantActions int
	}{
		{
			"same fault in cooldown",
			"uid-new", "Unschedulable", "cooldown", time.Minute, 0,
		},
		{
			"cooldown expired",
			"uid-new", "Unschedulable", "cooldown", -time.Second, 1,
		},
		{
			"pod recreated",
			"uid-old", "Unschedulable", "cooldown", time.Minute, 1,
		},
		{
			"fault changed",
			"uid-new", "OOMKilled", "cooldown", time.Minute, 1,
		},
		{
			"retry waiting",
			"uid-new", "Unschedulable", "retry", time.Minute, 0,
		},
		{
			"retry exhausted",
			"uid-new", "Unschedulable", "exhausted", time.Minute, 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, client := pendingController(t)
			defer c.queue.ShutDown()

			key := "cloudtask-dev/test-pod"

			c.states.Store(key, faultState{
				fault: fault{
					uid:   tt.uid,
					group: tt.group,
				},
				mode:  tt.mode,
				until: time.Now().Add(tt.remaining),
			})

			c.syncPod(t.Context(), key, 1)

			actions := client.Actions()

			if len(actions) != tt.wantActions {
				t.Fatalf(
					"API actions=%d, want %d",
					len(actions), tt.wantActions,
				)
			}

			if tt.wantActions == 0 {
				return
			}

			action, ok := actions[0].(ktesting.ListAction)
			if !ok {
				t.Fatalf("unexpected action type %T", actions[0])
			}

			if action.GetResource().Resource != "events" ||
				action.GetNamespace() != "cloudtask-dev" {
				t.Fatal("unexpected resource or namespace")
			}

			selector := action.GetListRestrictions().Fields

			uid, found := selector.RequiresExactMatch("involvedObject.uid")
			if !found || uid != "uid-new" {
				t.Fatalf("incorrect UID selector: %s", selector)
			}

			kind, found := selector.RequiresExactMatch("involvedObject.kind")
			if !found || kind != "Pod" {
				t.Fatalf("incorrect kind selector: %s", selector)
			}

			value, found := c.states.Load(key)
			if !found || value.(faultState).mode != "cooldown" {
				t.Fatal("expected a new cooldown record")
			}
		})
	}
}

// TestRetryEarlyWakeup 验证旧延迟任务不能吞掉新故障的重试。
func TestRetryEarlyWakeup(t *testing.T) {
	t.Setenv("DIAG_WEBHOOK_URL", "")

	synctest.Test(t, func(t *testing.T) {
		c, client := pendingController(t)
		defer c.queue.ShutDown()

		key := "cloudtask-dev/test-pod"

		current := fault{
			uid:   "uid-new",
			group: "Unschedulable",
		}

		// 模拟旧 Pod 遗留的延迟任务。
		c.queue.AddAfter(key, time.Second)
		synctest.Wait()

		// 新故障第一次失败，应该两秒后重试。
		c.retryFault(key, current, errors.New("HTTP 503"))
		synctest.Wait()

		time.Sleep(time.Second)
		synctest.Wait()

		if c.queue.Len() != 1 {
			t.Fatal("expected the earlier delayed task")
		}

		if !c.processNextItem(t.Context(), 1) {
			t.Fatal("worker stopped unexpectedly")
		}

		if len(client.Actions()) != 0 {
			t.Fatal("diagnosis executed before retry deadline")
		}

		if c.queue.NumRequeues(key) != 1 {
			t.Fatal("retry counter changed during early wakeup")
		}

		time.Sleep(time.Second)
		synctest.Wait()

		if c.queue.Len() != 1 {
			t.Fatal("new retry was lost after early wakeup")
		}

		if !c.processNextItem(t.Context(), 1) {
			t.Fatal("worker stopped unexpectedly")
		}

		if len(client.Actions()) != 1 {
			t.Fatal("expected evidence collection after retry deadline")
		}
	})
}

// TestPodSummaryOwner 验证摘要仅读取缓存对象中的直接 Controller OwnerReference。
func TestPodSummaryOwner(t *testing.T) {
	isCtrl := func(b bool) *bool { return &b }

	tests := []struct {
		name      string
		owners    []metav1.OwnerReference
		wantKind  string
		wantName  string
		forbidden string
	}{
		{
			name: "job controller",
			owners: []metav1.OwnerReference{
				{Kind: "Job", Name: "cloudtask-api-day6-27f91c5d", Controller: isCtrl(true)},
			},
			wantKind: "Job",
			wantName: "cloudtask-api-day6-27f91c5d",
		},
		{
			name: "replicaset controller",
			owners: []metav1.OwnerReference{
				{Kind: "ReplicaSet", Name: "cloudtask-api-7f8c9d", Controller: isCtrl(true)},
			},
			wantKind:  "ReplicaSet",
			wantName:  "cloudtask-api-7f8c9d",
			forbidden: "Deployment",
		},
		{
			name:     "standalone pod",
			owners:   nil,
			wantKind: "none",
			wantName: "none",
		},
		{
			name: "non-controller owner",
			owners: []metav1.OwnerReference{
				{Kind: "Job", Name: "non-ctrl-job", Controller: isCtrl(false)},
				{Kind: "ReplicaSet", Name: "nil-ctrl-rs"},
			},
			wantKind:  "none",
			wantName:  "none",
			forbidden: "non-ctrl-job",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace:       "cloudtask-dev",
					Name:            "cloudtask-api-day6-27f91c5d-95z5x",
					UID:             "uid-owner-test",
					OwnerReferences: tt.owners,
				},
				Status: corev1.PodStatus{Phase: corev1.PodRunning},
			}
			snapshot := pod.DeepCopy()

			summary := podSummary(pod)

			if !reflect.DeepEqual(pod, snapshot) {
				t.Fatal("podSummary mutated cached pod object")
			}
			if !strings.Contains(summary, "controllerKind="+tt.wantKind+"\n") {
				t.Fatalf("missing controllerKind=%s in summary:\n%s", tt.wantKind, summary)
			}
			if !strings.Contains(summary, "controllerName="+tt.wantName+"\n") {
				t.Fatalf("missing controllerName=%s in summary:\n%s", tt.wantName, summary)
			}
			if tt.forbidden != "" && strings.Contains(summary, tt.forbidden) {
				t.Fatalf("unexpected %q in summary:\n%s", tt.forbidden, summary)
			}
		})
	}
}
