package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"

	bootapi "github.com/containerd/containerd/api/runtime/bootstrap/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

// containerd 1.7 starts shims with the legacy protocol: the runtime options
// (a protobuf Any) on stdin, and it expects the shim address back as JSON.
// containerd 2.3's shim package only speaks the bootstrap protocol, which
// sends protobuf both ways. legacyStart translates between the two so the
// same shim binary runs under containerd 1.7 and 2.x.
type legacyStart struct {
	stdout *os.File
	result *os.File
}

// prepareStart inspects a "start" invocation. For a bootstrap-protocol caller
// it puts stdin back unchanged and returns nil. For a legacy caller it swaps
// stdin for equivalent bootstrap params and captures stdout, so finish can
// rewrite the result in the legacy format.
func prepareStart(args []string, stdin io.Reader) (*legacyStart, error) {
	input, err := io.ReadAll(io.LimitReader(stdin, 10<<20))
	if err != nil {
		return nil, fmt.Errorf("reading stdin: %w", err)
	}

	params, legacy, err := bootstrapParams(args, input, os.Getenv)
	if err != nil {
		return nil, err
	}
	if !legacy {
		return nil, replaceStdin(input)
	}

	data, err := proto.Marshal(params)
	if err != nil {
		return nil, fmt.Errorf("marshalling bootstrap params: %w", err)
	}
	if err := replaceStdin(data); err != nil {
		return nil, err
	}

	result, err := os.CreateTemp("", "zeropod-shim-start-")
	if err != nil {
		return nil, err
	}
	l := &legacyStart{stdout: os.Stdout, result: result}
	os.Stdout = result
	return l, nil
}

// finish writes the captured bootstrap result to the real stdout as the JSON
// containerd 1.7 parses.
func (l *legacyStart) finish() error {
	os.Stdout = l.stdout
	defer os.Remove(l.result.Name())
	defer l.result.Close()

	data, err := os.ReadFile(l.result.Name())
	if err != nil {
		return err
	}
	out, err := legacyResult(data)
	if err != nil {
		return err
	}
	_, err = l.stdout.Write(out)
	return err
}

// bootstrapParams returns the params a "start" invocation should run with,
// and whether the caller uses the legacy protocol. containerd 2.x always sets
// ContainerdVersion; containerd 1.7 sends a runtime options Any, or nothing.
// Legacy params mirror the shim package's own fallback for deprecated fields.
func bootstrapParams(args []string, input []byte, getenv func(string) string) (*bootapi.BootstrapParams, bool, error) {
	var params bootapi.BootstrapParams
	if len(input) > 0 && proto.Unmarshal(input, &params) == nil && params.GetContainerdVersion() != "" {
		return &params, false, nil
	}

	flags := flag.NewFlagSet("legacy", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	id := flags.String("id", "", "")
	namespace := flags.String("namespace", "", "")
	binary := flags.String("publish-binary", "", "")
	debug := flags.Bool("debug", false, "")
	// Defined so parsing doesn't stop at them.
	flags.String("address", "", "")
	flags.String("socket", "", "")
	flags.String("debug-socket", "", "")
	flags.String("bundle", "", "")
	flags.Bool("info", false, "")
	if err := flags.Parse(args); err != nil {
		return nil, false, fmt.Errorf("parsing legacy shim flags: %w", err)
	}

	params = bootapi.BootstrapParams{
		InstanceID:             *id,
		Namespace:              *namespace,
		ContainerdTtrpcAddress: getenv("TTRPC_ADDRESS"),
		ContainerdGrpcAddress:  getenv("GRPC_ADDRESS"),
		ContainerdBinary:       *binary,
	}
	if *debug {
		params.LogLevel = bootapi.LogLevel_LOG_LEVEL_DEBUG
	}

	if len(input) > 0 {
		var opts anypb.Any
		if err := proto.Unmarshal(input, &opts); err == nil && opts.GetTypeUrl() != "" {
			if err := params.AddExtension(&opts); err != nil {
				return nil, false, fmt.Errorf("adding runtime options: %w", err)
			}
		}
	}

	return &params, true, nil
}

// legacyResult converts a protobuf bootstrap result into the JSON that
// containerd 1.7 reads from a shim's start command.
func legacyResult(data []byte) ([]byte, error) {
	var result bootapi.BootstrapResult
	if err := proto.Unmarshal(data, &result); err != nil {
		return nil, fmt.Errorf("unmarshalling bootstrap result: %w", err)
	}
	return json.Marshal(struct {
		Version  int    `json:"version"`
		Address  string `json:"address"`
		Protocol string `json:"protocol"`
	}{
		Version:  int(result.GetVersion()),
		Address:  result.GetAddress(),
		Protocol: result.GetProtocol(),
	})
}

func replaceStdin(data []byte) error {
	r, w, err := os.Pipe()
	if err != nil {
		return err
	}
	go func() {
		_, _ = io.Copy(w, bytes.NewReader(data))
		w.Close()
	}()
	os.Stdin = r
	return nil
}

func isStart(args []string) bool {
	return len(args) > 0 && args[len(args)-1] == "start"
}
