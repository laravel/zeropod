package reuse

import (
	"time"

	"github.com/laravel/zeropod/activator"
)

func (act *Activator) AttachExec(activator.ExecFunc) error {
	return nil
}

func (act *Activator) SetProxyTimeout(d time.Duration) {}
