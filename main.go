package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
)

// 连接kubernetes、接收退出信号、启动控制器
func main() {
	kubeconfig := flag.String(
		"kubeconfig", "", "path to kubeconfig",
	)
	kubeContext := flag.String(
		"context", "", "kubeconfig context",
	)
	namespace := flag.String(
		"namespace", "default", "namespace to watch",
	)
	workers := flag.Int(
		"workers", 3, "number of diagnostic workers",
	)
	flag.Parse()

	logger := slog.New(
		slog.NewTextHandler(os.Stdout, nil),
	)
	slog.SetDefault(logger)

	if *workers < 1 || *namespace == "" {
		slog.Error("invalid workers or namespace")
		os.Exit(1)
	}

	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	loadingRules.ExplicitPath = *kubeconfig

	// config用来保存连接信息
	config, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		loadingRules,
		&clientcmd.ConfigOverrides{
			CurrentContext: *kubeContext,
		},
	).ClientConfig()

	if err != nil {
		slog.Error("load kubeconfig failed", "error", err)
		os.Exit(1)
	}

	// client用来调用api
	client, err := kubernetes.NewForConfig(config)

	if err != nil {
		slog.Error("create clientset failed", "error", err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	slog.Info("controller starting",
		"namespace", *namespace,
		"workers", *workers,
	)

	if err := runController(
		ctx, client, *namespace, *workers,
	); err != nil {
		slog.Error("controller failed", "error", err)
		os.Exit(1)
	}
	slog.Info("controller stopped")
}
