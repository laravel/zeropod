package activator

import (
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"syscall"
	"testing"

	"github.com/containerd/cgroups/v3/cgroup2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vishvananda/netlink"
)

func TestListeningSockets(t *testing.T) {
	ln, err := net.Listen("tcp", "localhost:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	port := uint16(ln.Addr().(*net.TCPAddr).Port)

	socks, err := ListeningSockets(os.Getpid())
	require.NoError(t, err)
	assert.True(t, slices.ContainsFunc(socks, func(s *netlink.Socket) bool {
		return s.ID.SourcePort == port
	}), "listener on port %d not found", port)

	// a pid in another netns must not see our listener
	cmd := exec.Command("sleep", "infinity")
	cmd.SysProcAttr = &syscall.SysProcAttr{Cloneflags: syscall.CLONE_NEWNET}
	if err := cmd.Start(); err != nil {
		t.Skipf("can't start process in new netns: %s", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	socks, err = ListeningSockets(cmd.Process.Pid)
	require.NoError(t, err)
	assert.Empty(t, socks)
}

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
