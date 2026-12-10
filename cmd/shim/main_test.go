package main

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"testing"

	bootapi "github.com/containerd/containerd/api/runtime/bootstrap/v1"
	"github.com/containerd/containerd/api/types"
	"github.com/containerd/containerd/api/types/runc/options"
	"github.com/containerd/containerd/v2/pkg/namespaces"
	"github.com/containerd/containerd/v2/pkg/shim"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

type fakeShim struct {
	params    *bootapi.BootstrapParams
	namespace string
}

func (f *fakeShim) Name() string { return "fake" }

func (f *fakeShim) Start(ctx context.Context, params *bootapi.BootstrapParams) (*bootapi.BootstrapResult, error) {
	f.params = params
	f.namespace, _ = namespaces.Namespace(ctx)
	return &bootapi.BootstrapResult{Version: 2, Address: "unix:///run/containerd/s/abc", Protocol: "ttrpc"}, nil
}

func (f *fakeShim) Stop(context.Context, string) (shim.StopStatus, error) {
	return shim.StopStatus{}, nil
}

func (f *fakeShim) Info(context.Context, io.Reader) (*types.RuntimeInfo, error) {
	return nil, nil
}

func TestLegacyStart(t *testing.T) {
	runcOpts, err := anypb.New(&options.Options{ShimCgroup: "/shim"})
	require.NoError(t, err)
	legacyInput, err := proto.Marshal(runcOpts)
	require.NoError(t, err)
	bootstrapInput, err := proto.Marshal(&bootapi.BootstrapParams{InstanceID: "foo", Namespace: "k8s.io"})
	require.NoError(t, err)

	startArgs := []string{"shim", "-namespace", "k8s.io", "-address", "/run/containerd/containerd.sock", "-publish-binary", "/usr/bin/containerd", "-id", "foo", "-debug", "start"}
	for name, tc := range map[string]struct {
		args        []string
		stdin       []byte
		wantHandled bool
	}{
		"legacy start": {
			args:        startArgs,
			stdin:       legacyInput,
			wantHandled: true,
		},
		"legacy start without options": {
			args:        startArgs,
			wantHandled: true,
		},
		"bootstrap start": {
			args:  startArgs,
			stdin: bootstrapInput,
		},
		"delete": {
			args:  []string{"shim", "-namespace", "k8s.io", "-id", "foo", "-bundle", "/bundle", "delete"},
			stdin: legacyInput,
		},
		"daemon": {
			args: []string{"shim", "-namespace", "k8s.io", "-id", "foo", "-address", "/run/containerd/containerd.sock"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			stdin, err := os.CreateTemp(t.TempDir(), "stdin")
			require.NoError(t, err)
			_, err = stdin.Write(tc.stdin)
			require.NoError(t, err)
			_, err = stdin.Seek(0, io.SeekStart)
			require.NoError(t, err)
			stdout, err := os.CreateTemp(t.TempDir(), "stdout")
			require.NoError(t, err)

			origArgs, origStdin, origStdout := os.Args, os.Stdin, os.Stdout
			t.Cleanup(func() { os.Args, os.Stdin, os.Stdout = origArgs, origStdin, origStdout })
			os.Args, os.Stdin, os.Stdout = tc.args, stdin, stdout
			t.Setenv("TTRPC_ADDRESS", "/run/containerd/containerd.sock.ttrpc")

			s := &fakeShim{}
			handled, err := legacyStart(context.Background(), s)
			require.NoError(t, err)
			assert.Equal(t, tc.wantHandled, handled)

			if !handled {
				assert.Nil(t, s.params)
				// stdin must still be readable for shim.RunShim
				rest, err := io.ReadAll(os.Stdin)
				require.NoError(t, err)
				assert.Equal(t, len(tc.stdin), len(rest))
				return
			}

			assert.Equal(t, "k8s.io", s.namespace)
			assert.Equal(t, "foo", s.params.InstanceID)
			assert.Equal(t, "k8s.io", s.params.Namespace)
			assert.Equal(t, "/run/containerd/containerd.sock", s.params.ContainerdGrpcAddress)
			assert.Equal(t, "/run/containerd/containerd.sock.ttrpc", s.params.ContainerdTtrpcAddress)
			assert.Equal(t, "/usr/bin/containerd", s.params.ContainerdBinary)
			assert.Equal(t, bootapi.LogLevel_LOG_LEVEL_DEBUG, s.params.LogLevel)
			assert.Empty(t, s.params.GetSocketDir())

			var got options.Options
			found, err := s.params.FindExtension(&got)
			require.NoError(t, err)
			assert.Equal(t, tc.stdin != nil, found)
			if found {
				assert.Equal(t, "/shim", got.ShimCgroup)
			}

			out, err := os.ReadFile(stdout.Name())
			require.NoError(t, err)
			var result struct {
				Version  int    `json:"version"`
				Address  string `json:"address"`
				Protocol string `json:"protocol"`
			}
			require.NoError(t, json.Unmarshal(out, &result))
			assert.Equal(t, 2, result.Version)
			assert.Equal(t, "unix:///run/containerd/s/abc", result.Address)
			assert.Equal(t, "ttrpc", result.Protocol)
		})
	}
}
