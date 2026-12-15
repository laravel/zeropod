package main

import (
	"encoding/json"
	"testing"

	bootapi "github.com/containerd/containerd/api/runtime/bootstrap/v1"
	"github.com/containerd/containerd/api/types/runc/options"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

// legacyArgs is how containerd 1.7.28 invokes a shim's start command.
var legacyArgs = []string{
	"-namespace", "k8s.io",
	"-address", "/run/containerd/containerd.sock",
	"-publish-binary", "/usr/bin/containerd",
	"-id", "abc123",
	"start",
}

func legacyEnv(key string) string {
	return map[string]string{
		"TTRPC_ADDRESS": "/run/containerd/containerd.sock.ttrpc",
		"GRPC_ADDRESS":  "/run/containerd/containerd.sock",
	}[key]
}

func TestBootstrapParamsFromContainerd2(t *testing.T) {
	sent := &bootapi.BootstrapParams{
		InstanceID:        "abc123",
		Namespace:         "k8s.io",
		ContainerdVersion: "v2.3.6",
	}
	input, err := proto.Marshal(sent)
	require.NoError(t, err)

	params, legacy, err := bootstrapParams(legacyArgs, input, legacyEnv)
	require.NoError(t, err)
	assert.False(t, legacy)
	assert.True(t, proto.Equal(sent, params))
}

func TestBootstrapParamsFromContainerd17WithRuncOptions(t *testing.T) {
	opts, err := anypb.New(&options.Options{SystemdCgroup: true, BinaryName: "runc"})
	require.NoError(t, err)
	input, err := proto.Marshal(opts)
	require.NoError(t, err)

	params, legacy, err := bootstrapParams(legacyArgs, input, legacyEnv)
	require.NoError(t, err)
	assert.True(t, legacy)
	assert.Equal(t, "abc123", params.GetInstanceID())
	assert.Equal(t, "k8s.io", params.GetNamespace())
	assert.Equal(t, "/usr/bin/containerd", params.GetContainerdBinary())
	assert.Equal(t, "/run/containerd/containerd.sock.ttrpc", params.GetContainerdTtrpcAddress())
	assert.Equal(t, "/run/containerd/containerd.sock", params.GetContainerdGrpcAddress())
	assert.Equal(t, bootapi.LogLevel_LOG_LEVEL_INFO, params.GetLogLevel())

	require.Len(t, params.GetExtensions(), 1)
	var got options.Options
	require.NoError(t, params.GetExtensions()[0].GetValue().UnmarshalTo(&got))
	assert.True(t, got.GetSystemdCgroup())
	assert.Equal(t, "runc", got.GetBinaryName())
}

func TestBootstrapParamsFromContainerd17WithoutOptions(t *testing.T) {
	args := append(append([]string{}, legacyArgs[:len(legacyArgs)-1]...), "-debug", "start")

	params, legacy, err := bootstrapParams(args, nil, legacyEnv)
	require.NoError(t, err)
	assert.True(t, legacy)
	assert.Equal(t, "abc123", params.GetInstanceID())
	assert.Equal(t, bootapi.LogLevel_LOG_LEVEL_DEBUG, params.GetLogLevel())
	assert.Empty(t, params.GetExtensions())
}

func TestLegacyResultIsTheJSONContainerd17Parses(t *testing.T) {
	data, err := proto.Marshal(&bootapi.BootstrapResult{
		Version:  2,
		Address:  "unix:///run/containerd/s/0123abcd",
		Protocol: "ttrpc",
	})
	require.NoError(t, err)

	out, err := legacyResult(data)
	require.NoError(t, err)

	// Mirrors containerd 1.7's parseStartResponse.
	var params struct {
		Version  int    `json:"version"`
		Address  string `json:"address"`
		Protocol string `json:"protocol"`
	}
	require.NoError(t, json.Unmarshal(out, &params))
	assert.Equal(t, 2, params.Version)
	assert.Equal(t, "unix:///run/containerd/s/0123abcd", params.Address)
	assert.Equal(t, "ttrpc", params.Protocol)
}

func TestIsStart(t *testing.T) {
	assert.True(t, isStart(legacyArgs))
	assert.False(t, isStart([]string{"-namespace", "k8s.io", "-id", "abc123", "delete"}))
	assert.False(t, isStart(nil))
}
