package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestToolLoop(t *testing.T) {
	const validDiagnosis = `{
		"root_cause": "application exited",
		"evidence": ["exit code 3"],
		"next_check": "check application logs"
	}`

	tests := []struct {
		name         string
		finalContent string
		duplicateID  bool
		endlessTools bool
		wantRequests int32
		wantError    string
	}{
		{
			name:         "successful tool loop",
			finalContent: validDiagnosis,
			wantRequests: 2,
		},
		{
			name:         "malformed diagnosis JSON",
			finalContent: "invalid JSON",
			wantRequests: 2,
			wantError:    "decode diagnosis",
		},
		{
			name: "missing evidence",
			finalContent: `{
				"root_cause": "unknown",
				"evidence": [],
				"next_check": "check logs"
			}`,
			wantRequests: 2,
			wantError:    "missing required diagnosis field",
		},
		{
			name:         "duplicate tool call ID",
			duplicateID:  true,
			wantRequests: 1,
			wantError:    "invalid or duplicate tool call ID",
		},
		{
			name:         "exceed maximum rounds",
			endlessTools: true,
			wantRequests: maxToolRounds + 1,
			wantError:    "tool call budget exceeded",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var requests atomic.Int32

			server := httptest.NewServer(
				http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					round := int(requests.Add(1))

					if r.Method != http.MethodPost ||
						r.URL.Path != "/chat/completions" {
						t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
					}

					var req struct {
						Messages   []message         `json:"messages"`
						Tools      []json.RawMessage `json:"tools"`
						ToolChoice string            `json:"tool_choice"`
					}

					if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
						t.Errorf("decode request: %v", err)
						http.Error(w, "bad request", http.StatusBadRequest)
						return
					}

					if round == 1 {
						if len(req.Tools) != 3 || req.ToolChoice != "required" {
							t.Error("first request must require tools")
						}

						if len(req.Messages) != 2 ||
							req.Messages[0].Role != "system" ||
							req.Messages[1].Role != "user" {
							t.Error("missing initial system or user message")
						}
					}

					if round > maxToolRounds && len(req.Tools) != 0 {
						t.Error("final round must not advertise tools")
					}

					if round == 2 {
						verifyToolHistory(t, req.Messages)
					}

					reply := message{Role: "assistant"}
					finish := "stop"

					if round == 1 || tt.endlessTools {
						summary := toolCall{
							ID:   fmt.Sprintf("summary-%d", round),
							Type: "function",
							ExtraContent: json.RawMessage(
								`{"google":{"thought_signature":"test-signature"}}`,
							),
						}

						summary.Function.Name = "pod_summary"
						summary.Function.Arguments = `{}`

						logs := toolCall{
							ID:   fmt.Sprintf("logs-%d", round),
							Type: "function",
						}

						// 故意传入字符串类型，验证工具错误回传。
						logs.Function.Name = "pod_logs"
						logs.Function.Arguments = `{"previous":"true"}`

						if tt.duplicateID {
							logs.ID = summary.ID
						}

						reply.Calls = []toolCall{summary, logs}
						finish = "tool_calls"
					} else {
						reply.Content = tt.finalContent
					}

					w.Header().Set("Content-Type", "application/json")

					err := json.NewEncoder(w).Encode(map[string]any{
						"choices": []any{
							map[string]any{
								"finish_reason": finish,
								"message":       reply,
							},
						},
					})

					if err != nil {
						t.Errorf("encode response: %v", err)
					}
				}),
			)
			defer server.Close()

			c := &Controller{
				llm: &llmClient{
					endpoint: server.URL + "/chat/completions",
					model:    "test-model",
				},
			}

			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod",
					Namespace: "cloudtask-dev",
					UID:       "uid-test",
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

			d, err := c.diagnose(
				t.Context(), pod, "app", "app: Error (exit=3)",
			)

			if requests.Load() != tt.wantRequests {
				t.Fatalf(
					"requests=%d, want %d",
					requests.Load(), tt.wantRequests,
				)
			}

			if tt.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantError) {
					t.Fatalf("error=%v, want %q", err, tt.wantError)
				}
				return
			}

			if err != nil {
				t.Fatal(err)
			}

			if d.RootCause != "application exited" ||
				len(d.Evidence) != 1 ||
				d.NextCheck != "check application logs" {
				t.Fatalf("unexpected diagnosis: %+v", d)
			}
		})
	}
}

func verifyToolHistory(t *testing.T, history []message) {
	t.Helper()

	if len(history) != 5 {
		t.Errorf("history length=%d, want 5", len(history))
		return
	}

	assistant := history[2]
	summary := history[3]
	logs := history[4]

	if assistant.Role != "assistant" || len(assistant.Calls) != 2 {
		t.Error("original assistant tool calls were not preserved")
		return
	}

	if !strings.Contains(
		string(assistant.Calls[0].ExtraContent),
		"test-signature",
	) {
		t.Error("Gemini extra_content was lost")
	}

	if summary.Role != "tool" ||
		summary.CallID != "summary-1" ||
		!strings.Contains(summary.Content, "exitCode=3") {
		t.Errorf("invalid summary result: %+v", summary)
	}

	if logs.Role != "tool" ||
		logs.CallID != "logs-1" ||
		!strings.Contains(logs.Content, "tool error:") {
		t.Errorf("invalid tool error result: %+v", logs)
	}
}
