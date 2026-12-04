package activator

import (
	"context"
	"os/exec"
	"time"
)

type ExecFunc func(*exec.Cmd) ([]byte, error)

type Activator interface {
	Start(ctx context.Context, pid int, listeners Listeners, skipStart bool) error
	Started() bool
	Reset() error
	DisableRedirects() error
	AttachExec(ExecFunc) error
	SetProxyTimeout(d time.Duration)
	SetConnectTimeout(d time.Duration)
	LastActivity(port uint16) (time.Time, error)
	Stop(ctx context.Context)
	GetListeners(ctx context.Context, pid int) []Listener
	ForwardToTarget(ctx context.Context, addr string) error
	ForwardLastConnect() time.Time
}
