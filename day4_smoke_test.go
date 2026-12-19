package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"
)

func TestDay4Smoke(t *testing.T) {
	t.Setenv("DIAG_WEBHOOK_URL", "")

	var requests atomic.Int32

	server := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := requests.Add(1)

			w.Header().Set("Content-Type", "application/json")

			// 前四次请求模拟模型服务不可用。
			if n <= 4 {
				w.WriteHeader(http.StatusServiceUnavailable)

				fmt.Fprint(w, `{
					"error": {
						"message": "model unavailable",
						"code": 503
					}
				}`)
				return
			}

			// 第五次请求让模型调用 pod_summary。
			if n == 5 {
				fmt.Fprint(w, `{
					"choices": [{
						"finish_reason": "tool_calls",
						"message": {
							"role": "assistant",
							"content": "",
							"tool_calls": [{
								"id": "call_day4",
								"type": "function",
								"function": {
									"name": "pod_summary",
									"arguments": "{}"
								}
							}]
						}
					}]
				}`)
				return
			}

			// 第六次请求返回结构化诊断结论。
			fmt.Fprint(w, `{
				"choices": [{
					"finish_reason": "stop",
					"message": {
						"role": "assistant",
						"content": "{\"root_cause\":\"container exited\",\"evidence\":[\"exit code 3\"],\"next_check\":\"check startup logs\"}"
					}
				}]
			}`)
		}),
	)
	defer server.Close()

	indexer := cache.NewIndexer(
		cache.MetaNamespaceKeyFunc,
		cache.Indexers{},
	)

	llm := &llmClient{
		endpoint: server.URL + "/chat/completions",
		model:    "day4-test-model",
	}

	c, err := newController(nil, indexer, llm)
	if err != nil {
		t.Fatal(err)
	}
	defer c.queue.ShutDown()

	ctx, cancel := context.WithTimeout(
		context.Background(),
		30*time.Second,
	)
	defer cancel()

	// 避免异常情况下 Get 永久阻塞。
	stop := context.AfterFunc(ctx, c.queue.ShutDown)
	defer stop()

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "cloudtask-dev",
			Name:      "diag-day4",
			UID:       "uid-001",
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{
				{
					Name: "app",
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{
							Reason:   "Error",
							ExitCode: 3,
						},
					},
				},
			},
		},
	}

	if err := indexer.Add(pod); err != nil {
		t.Fatal(err)
	}

	key := "cloudtask-dev/diag-day4"

	process := func() {
		t.Helper()

		if !c.processNextItem(ctx, 1) {
			t.Fatalf("worker stopped unexpectedly: %v", ctx.Err())
		}
	}

	// 1. 首次诊断失败。
	c.enqueue(pod)
	process()

	if requests.Load() != 1 {
		t.Fatal("expected one initial HTTP request")
	}

	if c.queue.NumRequeues(key) != 1 {
		t.Fatal("expected first retry to be scheduled")
	}

	// 2. 退避期间模拟 Informer 再次收到更新。
	c.enqueue(pod)
	process()

	if requests.Load() != 1 {
		t.Fatal("ordinary Add bypassed retry backoff")
	}

	if c.queue.NumRequeues(key) != 1 {
		t.Fatal("skipping an update cleared retry history")
	}

	// 3. 等待原生 Workqueue 执行 2s、4s、8s 三次重试。
	for i := 0; i < maxRetries; i++ {
		process()
	}

	if requests.Load() != 4 {
		t.Fatalf("expected 4 requests, got %d", requests.Load())
	}

	if c.queue.NumRequeues(key) != 0 {
		t.Fatal("retry count was not reset after exhaustion")
	}

	// 4. 重试耗尽后，同一故障应进入冷却状态。
	c.enqueue(pod)
	process()

	if requests.Load() != 4 {
		t.Fatal("exhausted fault triggered another diagnosis")
	}

	// 5. 模拟同名重建的 Pod，必须允许新 UID 立即诊断。
	newPod := pod.DeepCopy()
	newPod.UID = "uid-002"

	if err := indexer.Update(newPod); err != nil {
		t.Fatal(err)
	}

	c.enqueue(newPod)
	process()

	if requests.Load() != 6 {
		t.Fatalf(
			"expected a complete tool calling loop, got %d requests",
			requests.Load(),
		)
	}

	value, exists := c.states.Load(key)
	if !exists || value.(faultState).mode != "cooldown" {
		t.Fatal("successful diagnosis did not enter cooldown")
	}

	// 6. Error 切换为 CrashLoopBackOff，仍然属于同一故障。
	waitingPod := newPod.DeepCopy()

	waitingPod.Status.ContainerStatuses[0].State = corev1.ContainerState{
		Waiting: &corev1.ContainerStateWaiting{
			Reason: "CrashLoopBackOff",
		},
	}

	if err := indexer.Update(waitingPod); err != nil {
		t.Fatal(err)
	}

	c.enqueue(waitingPod)
	process()

	if requests.Load() != 6 {
		t.Fatal("CrashLoopBackOff bypassed cooldown")
	}

	// 7. 模拟错过删除事件后收到墓碑对象。
	if err := indexer.Delete(waitingPod); err != nil {
		t.Fatal(err)
	}

	c.enqueue(cache.DeletedFinalStateUnknown{
		Key: key,
		Obj: waitingPod,
	})

	process()

	if _, exists := c.states.Load(key); exists {
		t.Fatal("fault state was not cleared after deletion")
	}

	t.Log("Day 4 smoke test passed")
}
