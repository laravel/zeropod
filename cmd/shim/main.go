package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"

	bootapi "github.com/containerd/containerd/api/runtime/bootstrap/v1"
	"github.com/containerd/containerd/v2/cmd/containerd-shim-runc-v2/manager"
	"github.com/containerd/containerd/v2/pkg/namespaces"
	"github.com/containerd/containerd/v2/pkg/shim"
	"github.com/laravel/zeropod/activator"
	shimv1 "github.com/laravel/zeropod/api/shim/v1"
	zshim "github.com/laravel/zeropod/shim"
	_ "github.com/laravel/zeropod/shim/task/plugin"
	"github.com/opencontainers/runtime-spec/specs-go"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func main() {
	if attachActivator() {
		return
	}
	ctx := context.Background()
	s := zeropodShim{Shim: manager.NewShimManager(zshim.RuntimeName)}
	handled, err := legacyStart(ctx, s)
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: %s", s.Name(), err)
		os.Exit(1)
	}
	if handled {
		return
	}
	shim.RunShim(ctx, s)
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

// legacyStart handles the start action of containerd before 2.3, which
// [shim.RunShim] refuses. That containerd passes the shim options as flags and
// env vars and the runtime options as an Any on stdin, and expects the result
// as JSON on stdout. It returns false for any other invocation, with stdin
// left intact for [shim.RunShim].
func legacyStart(ctx context.Context, s shim.Shim) (bool, error) {
	flags := flag.NewFlagSet(os.Args[0], flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	namespace := flags.String("namespace", "", "")
	id := flags.String("id", "", "")
	address := flags.String("address", "", "")
	publishBinary := flags.String("publish-binary", "", "")
	debug := flags.Bool("debug", false, "")
	// the remaining flags of [shim.RunShim], only so parsing does not fail.
	flags.String("socket", "", "")
	flags.String("debug-socket", "", "")
	flags.String("bundle", "", "")
	flags.Bool("v", false, "")
	flags.Bool("version", false, "")
	flags.Bool("info", false, "")
	if err := flags.Parse(os.Args[1:]); err != nil || flags.Arg(0) != "start" {
		return false, nil
	}

	input, err := io.ReadAll(io.LimitReader(os.Stdin, 10<<20))
	if err != nil {
		return false, fmt.Errorf("reading stdin: %w", err)
	}
	// the same check shim.RunShim does to detect bootstrap params.
	params := &bootapi.BootstrapParams{}
	if len(input) > 0 && proto.Unmarshal(input, params) == nil &&
		params.InstanceID == *id && params.Namespace == *namespace {
		return false, restoreStdin(input)
	}

	params = &bootapi.BootstrapParams{
		InstanceID:             *id,
		Namespace:              *namespace,
		LogLevel:               bootapi.LogLevel_LOG_LEVEL_INFO,
		ContainerdGrpcAddress:  *address,
		ContainerdTtrpcAddress: os.Getenv("TTRPC_ADDRESS"),
		ContainerdBinary:       *publishBinary,
	}
	if *debug {
		params.LogLevel = bootapi.LogLevel_LOG_LEVEL_DEBUG
	}
	if len(input) > 0 {
		opts := &anypb.Any{}
		if err := proto.Unmarshal(input, opts); err != nil {
			return true, fmt.Errorf("unmarshaling runtime options: %w", err)
		}
		if err := params.AddExtension(opts); err != nil {
			return true, fmt.Errorf("adding runtime options: %w", err)
		}
	}

	result, err := s.Start(namespaces.WithNamespace(ctx, *namespace), params)
	if err != nil {
		return true, err
	}
	data, err := json.Marshal(struct {
		Version  int32  `json:"version"`
		Address  string `json:"address"`
		Protocol string `json:"protocol"`
	}{
		Version:  result.Version,
		Address:  result.Address,
		Protocol: result.Protocol,
	})
	if err != nil {
		return true, fmt.Errorf("marshaling bootstrap params: %w", err)
	}
	_, err = os.Stdout.Write(data)
	return true, err
}

// restoreStdin replaces stdin with a pipe that yields data again.
func restoreStdin(data []byte) error {
	r, w, err := os.Pipe()
	if err != nil {
		return err
	}
	go func() {
		_, _ = w.Write(data)
		_ = w.Close()
	}()
	os.Stdin = r
	return nil
}
