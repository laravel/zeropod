package activator

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/containerd/cgroups/v3/cgroup2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestContainerPidsCgroup(t *testing.T) {
	group, err := cgroup2.PidGroupPath(os.Getpid())
	require.NoError(t, err)

	nested, err := os.MkdirTemp(filepath.Join(cgroupRoot, group), "nested-")
	if err != nil {
		t.Skipf("can't create nested cgroup: %s", err)
	}
	t.Cleanup(func() { _ = os.Remove(nested) })

	cmd := exec.Command("sleep", "infinity")
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	require.NoError(t, os.WriteFile(filepath.Join(nested, "cgroup.procs"), []byte(strconv.Itoa(cmd.Process.Pid)), 0o644))

	pids, err := ContainerPids(os.Getpid())
	require.NoError(t, err)
	assert.Contains(t, pids, os.Getpid())
	assert.Contains(t, pids, cmd.Process.Pid)
	assert.IsIncreasing(t, pids)

	pids, err = ContainerPids(cmd.Process.Pid)
	require.NoError(t, err)
	assert.Equal(t, []int{cmd.Process.Pid}, pids)
}
