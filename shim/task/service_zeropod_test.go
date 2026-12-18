package task

import (
	"sync"
	"testing"
	"time"

	eventstypes "github.com/containerd/containerd/api/events"
	"github.com/containerd/containerd/v2/cmd/containerd-shim-runc-v2/process"
	"github.com/containerd/containerd/v2/cmd/containerd-shim-runc-v2/runc"
	zshim "github.com/laravel/zeropod/shim"
)

func TestPreventExitBeforeRegistration(t *testing.T) {
	container := &runc.Container{ID: "starting"}
	p := &earlyExitProcess{id: container.ID, pid: 42}
	cp := containerProcess{Container: container, Process: p}
	w := &wrapper{
		zeropodContainers: map[string]*zshim.Container{
			// Create publishes the Zeropod container before Start calls Register.
			// Its process references are still nil when an early exit arrives.
			container.ID: {
				CheckpointRestore: &sync.Mutex{},
			},
		},
	}

	if w.preventExit(cp) {
		t.Fatal("exit before registration must reach the task service")
	}
}

func TestPropagateExit(t *testing.T) {
	const id = "container"
	initial := &exitTrackingProcess{pid: 10}
	restored := &exitTrackingProcess{pid: 20}

	for name, exit := range map[string]*eventstypes.TaskExit{
		"exec":          {ContainerID: id, ID: "exec", Pid: 20, ExitStatus: 2},
		"other process": {ContainerID: id, ID: id, Pid: 30, ExitStatus: 2},
	} {
		propagateExit(initial, restored, exit)
		if initial.calls != 0 {
			t.Fatalf("initial process exited on %s exit", name)
		}
	}

	propagateExit(initial, initial, &eventstypes.TaskExit{ContainerID: id, ID: id, Pid: 10, ExitStatus: 1})
	if initial.calls != 0 {
		t.Fatal("initial process set as exited without a restore")
	}

	propagateExit(initial, restored, &eventstypes.TaskExit{ContainerID: id, ID: id, Pid: 20, ExitStatus: 1})
	if initial.ExitedAt().IsZero() || initial.ExitStatus() != 1 {
		t.Fatalf("initial process not exited with restored status: %+v", initial)
	}
}

type exitTrackingProcess struct {
	process.Process
	pid      int
	exitedAt time.Time
	status   int
	calls    int
}

func (p *exitTrackingProcess) Pid() int            { return p.pid }
func (p *exitTrackingProcess) ExitedAt() time.Time { return p.exitedAt }
func (p *exitTrackingProcess) ExitStatus() int     { return p.status }
func (p *exitTrackingProcess) SetExited(status int) {
	p.exitedAt = time.Now()
	p.status = status
	p.calls++
}

// Only identity is needed by the exit interceptor. Embedding the interface makes
// unexpected process operations fail instead of silently accepting them.
type earlyExitProcess struct {
	process.Process
	id  string
	pid int
}

func (p *earlyExitProcess) ID() string { return p.id }
func (p *earlyExitProcess) Pid() int   { return p.pid }
