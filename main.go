package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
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

	inCluster := flag.Bool(
		"in-cluster", false, "use service account credentials",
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

	if *inCluster && (*kubeconfig != "" || *kubeContext != "") {
		slog.Error("in-cluster cannot be combined with kubeconfig or context")
		os.Exit(1)
	}

	var config *rest.Config
	var err error

	if *inCluster {
		config, err = rest.InClusterConfig()
	} else {
		loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
		loadingRules.ExplicitPath = *kubeconfig

		// config用来保存连接信息
		config, err = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
			loadingRules,
			&clientcmd.ConfigOverrides{
				CurrentContext: *kubeContext,
			},
		).ClientConfig()
	}

	if err != nil {
		slog.Error("load kubernetes config failed", "error", err)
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
		"in_cluster", *inCluster,
	)

	if err := runController(
		ctx, client, *namespace, *workers,
	); err != nil {
		slog.Error("controller failed", "error", err)
		os.Exit(1)
	}
	slog.Info("controller stopped")
}
