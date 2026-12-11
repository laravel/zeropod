package shim

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/containerd/containerd/v2/cmd/containerd-shim-runc-v2/process"
	"github.com/containerd/containerd/v2/cmd/containerd-shim-runc-v2/runc"
	"github.com/containerd/containerd/v2/pkg/stdio"
	v1 "github.com/laravel/zeropod/api/shim/v1"
	"github.com/opencontainers/runtime-spec/specs-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeProcess struct {
	process.Process
	exitStatus atomic.Int32
}

func (p *fakeProcess) Stdio() stdio.Stdio   { return stdio.Stdio{} }
func (p *fakeProcess) SetExited(status int) { p.exitStatus.Store(int32(status)) }

// newFailingRestoreContainer returns a scaled down container whose bundle has
// no config.json, so every restore attempt fails right away.
func newFailingRestoreContainer(t *testing.T, annotations map[string]string) (*Container, *fakeProcess) {
	cfg, err := v1.NewConfig(t.Context(), &specs.Spec{Annotations: annotations})
	require.NoError(t, err)
	cfg.CapacityRequest = false

	proc := &fakeProcess{}
	proc.exitStatus.Store(-1)
	return &Container{
		id:                t.Name(),
		Container:         &runc.Container{Bundle: t.TempDir()},
		context:           t.Context(),
		CheckpointRestore: &sync.Mutex{},
		cfg:               cfg,
		metrics:           &v1.ContainerMetrics{},
		events:            make(chan *v1.ContainerStatus, 100),
		process:           proc,
		initialProcess:    proc,
		scaledDown:        true,
	}, proc
}

func TestRestoreFailureIsFinal(t *testing.T) {
	c, proc := newFailingRestoreContainer(t, map[string]string{})

	handler := c.restoreHandler(t.Context())
	wg := sync.WaitGroup{}
	for range 10 {
		wg.Go(func() {
			_, err := handler()
			assert.ErrorIs(t, err, ErrRecoveryFailed)
		})
	}
	wg.Wait()

	assert.True(t, c.restoreFailed)
	assert.EqualValues(t, 1, c.metrics.RestoreErrors, "only the first restore should be attempted")
	assert.EqualValues(t, 1, proc.exitStatus.Load())
}

func TestFailedColdStartIsNotFinal(t *testing.T) {
	c, _ := newFailingRestoreContainer(t, map[string]string{
		v1.DisableCheckpoiningAnnotationKey: "true",
	})

	_, _, err := c.Restore(t.Context())
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrRecoveryFailed)
	assert.False(t, c.restoreFailed)
}
