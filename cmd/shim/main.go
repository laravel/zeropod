package main

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"

	bootapi "github.com/containerd/containerd/api/runtime/bootstrap/v1"
	"github.com/containerd/containerd/v2/cmd/containerd-shim-runc-v2/manager"
	"github.com/containerd/containerd/v2/pkg/shim"
	"github.com/laravel/zeropod/activator"
	shimv1 "github.com/laravel/zeropod/api/shim/v1"
	zshim "github.com/laravel/zeropod/shim"
	_ "github.com/laravel/zeropod/shim/task/plugin"
	"github.com/opencontainers/runtime-spec/specs-go"
)

func main() {
	if attachActivator() {
		return
	}
	shim.RunShim(context.Background(), zeropodShim{Shim: manager.NewShimManager(zshim.RuntimeName)})
}

// zeropodShim wraps the runc [shim.Shim] to report task API v2, as the task
// service is only registered as v2, and to write the shim address file.
type zeropodShim struct {
	shim.Shim
}

func (s zeropodShim) Start(ctx context.Context, params *bootapi.BootstrapParams) (*bootapi.BootstrapResult, error) {
	result, err := s.Shim.Start(ctx, params)
	if err != nil {
		return nil, err
	}
	result.Version = 2
	path, err := filepath.Abs("address")
	if err != nil {
		return nil, err
	}
	if err := shimv1.WriteAddress(path, result.Address); err != nil {
		return nil, err
	}
	return result, nil
}

func attachActivator() bool {
	if len(os.Args) < 3 || os.Args[1] != activator.AttachActivatorFlag {
		return false
	}
	log := slog.Default()
	pid, err := strconv.Atoi(os.Args[2])
	if err != nil {
		log.Error("converting pid", "error", err)
		os.Exit(1)
	}
	cfg, err := shimv1.NewConfig(context.Background(), &specs.Spec{})
	if err != nil {
		log.Error("loading config", "error", err)
		os.Exit(1)
	}
	bpf, err := activator.InitBPF(
		pid, log,
		activator.TrackerIgnoreLocalhost(cfg.TrackerIgnoreLocalhost),
		activator.ShimManaged(),
	)
	if err != nil {
		log.Error("unable to initialize BPF", "error", err)
		os.Exit(1)
	}
	if err := bpf.AttachInNetNS(pid, activator.DefaultIfaces...); err != nil {
		log.Error("attaching activator", "error", err)
		os.Exit(1)
	}
	return true
}
