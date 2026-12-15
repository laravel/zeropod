package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"

	bootapi "github.com/containerd/containerd/api/runtime/bootstrap/v1"
	"github.com/containerd/containerd/api/types"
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
	var legacy *legacyStart
	if isStart(os.Args[1:]) {
		var err error
		if legacy, err = prepareStart(os.Args[1:], os.Stdin); err != nil {
			fmt.Fprintf(os.Stderr, "%s: %s", zshim.RuntimeName, err)
			os.Exit(1)
		}
	}
	shim.RunShim(context.Background(), newCompatManager())
	if legacy != nil {
		if err := legacy.finish(); err != nil {
			fmt.Fprintf(os.Stderr, "%s: %s", zshim.RuntimeName, err)
			os.Exit(1)
		}
	}
}

// compatManager is a wrapper around [shim.Shim] that allows us to control
// the task API version. Together with legacyStart, this makes it possible to
// use the containerd v2 shim with containerd 1.7.
type compatManager struct {
	mgr shim.Shim
}

func (cm compatManager) Name() string {
	return cm.mgr.Name()
}

func (cm compatManager) Start(ctx context.Context, params *bootapi.BootstrapParams) (*bootapi.BootstrapResult, error) {
	result, err := cm.mgr.Start(ctx, params)
	if err != nil {
		return result, err
	}
	// TODO: would be nice to detect the containerd version and set 3 for 2.0+.
	// So far it looks like this is not possible. Since containerd v2 works with
	// task v2 right now, this is not a big issue.
	result.Version = 2
	path, err := filepath.Abs("address")
	if err != nil {
		return result, err
	}
	if err := shimv1.WriteAddress(path, result.Address); err != nil {
		return result, err
	}
	return result, err
}

func (cm compatManager) Stop(ctx context.Context, id string) (shim.StopStatus, error) {
	return cm.mgr.Stop(ctx, id)
}

func (cm compatManager) Info(ctx context.Context, optionsR io.Reader) (*types.RuntimeInfo, error) {
	info, err := cm.mgr.Info(ctx, optionsR)
	return info, err
}

func newCompatManager() shim.Shim {
	return &compatManager{mgr: manager.NewShimManager(zshim.RuntimeName)}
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
