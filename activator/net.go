package activator

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/containerd/cgroups/v3/cgroup2"
	"github.com/containerd/log"
	"github.com/prometheus/procfs"
	"golang.org/x/sys/unix"
)

const cgroupRoot = "/sys/fs/cgroup"

type Network string

const (
	NetworkTCPAny   Network = "tcp"
	NetworkTCP4     Network = "tcp4"
	NetworkTCP6ONLY Network = "tcp6"
)

type Listener struct {
	Port    uint16   `json:"port"`
	Network Network  `json:"network"`
	UID     uint64   `json:"uid"`
	Inode   uint32   `json:"-"`
	OrigFd  int      `json:"-"`
	HostPID int      `json:"-"`
	FD      *os.File `json:"-"`
	ownsFD  bool
}

type Listeners []Listener

func (lns Listeners) String() string {
	parts := make([]string, 0, len(lns))
	for _, ln := range lns {
		parts = append(parts, fmt.Sprintf("%d/%s", ln.Port, ln.Network))
	}
	return strings.Join(parts, ", ")
}

func (lns Listeners) Ports() []uint16 {
	ports := map[uint16]struct{}{}
	for _, ln := range lns {
		ports[ln.Port] = struct{}{}
	}
	return slices.Collect(maps.Keys(ports))
}

func (ln Listener) OwnsFD() bool {
	return ln.ownsFD
}

var ErrExpectedListeningSockets = errors.New("expected listening sockets not found")

// GetListenersOfPID gets all [Listeners] in the pid namespace.
func GetListenersOfPID(ctx context.Context, pid int, ignoredInodes ...uint64) (Listeners, error) {
	return getListenersOfPID(ctx, pid, true, ignoredInodes...)
}

// GetListenersOfPIDWithFD gets all [Listeners] in the pid namespace.
// It's the callers responsibility to close the returned listener FDs.
func GetListenersOfPIDWithFD(ctx context.Context, pid int, ignoredInodes ...uint64) (Listeners, error) {
	return getListenersOfPID(ctx, pid, false, ignoredInodes...)
}

func getListenersOfPID(ctx context.Context, pid int, closeFD bool, ignoredInodes ...uint64) (Listeners, error) {
	fs, err := procfs.NewFS("/proc/" + strconv.Itoa(pid))
	if err != nil {
		return nil, err
	}

	//lint:ignore SA1019 TODO: switch to netlink sock_diag
	netTCP4, err := fs.NetTCP()
	if err != nil {
		return nil, err
	}
	//lint:ignore SA1019 TODO: switch to netlink sock_diag
	netTCP6, err := fs.NetTCP6()
	if err != nil {
		return nil, err
	}

	listeners := Listeners{}
	const tcpListen = 10
	for _, sock := range netTCP4 {
		if sock.St == tcpListen {
			if slices.Contains(ignoredInodes, uint64(sock.Inode)) {
				continue
			}
			listeners = append(listeners, Listener{
				Port:    uint16(sock.LocalPort),
				Network: NetworkTCP4,
				Inode:   uint32(sock.Inode),
				UID:     sock.UID,
			})
		}
	}
	for _, sock := range netTCP6 {
		if sock.St == tcpListen {
			if slices.Contains(ignoredInodes, uint64(sock.Inode)) {
				continue
			}
			listeners = append(listeners, Listener{
				Port:    uint16(sock.LocalPort),
				Network: NetworkTCPAny,
				Inode:   uint32(sock.Inode),
				UID:     sock.UID,
			})
		}
	}

	pids, err := ContainerPids(pid)
	if err != nil {
		return nil, err
	}

	inos := map[uint32]struct{}{}
	for _, cpid := range pids {
		for i, listener := range listeners {
			if _, ok := inos[listener.Inode]; ok {
				continue
			}
			if slices.Contains(ignoredInodes, uint64(listener.Inode)) {
				continue
			}
			target, err := socketFdNum(cpid, []uint32{listener.Inode})
			if err != nil {
				log.G(ctx).WithError(err).Debug("getting socket fd")
				continue
			}
			pidfd, err := unix.PidfdOpen(cpid, 0)
			if err != nil {
				log.G(ctx).WithError(err).Debug("pidfdopen")
				continue
			}
			//nolint:errcheck
			defer unix.Close(pidfd)

			fd, err := unix.PidfdGetfd(pidfd, target, 0)
			if err != nil {
				log.G(ctx).WithError(err).Debug("pidfdgetfd")
				continue
			}

			sockaddr, err := unix.Getsockname(fd)
			if err != nil {
				log.G(ctx).WithError(err).Debug("getsockname")
				_ = unix.Close(fd)
				continue
			}
			var port int
			switch sa := sockaddr.(type) {
			case *unix.SockaddrInet4:
				port = sa.Port
			case *unix.SockaddrInet6:
				port = sa.Port
			}
			if listener.Port != uint16(port) {
				_ = unix.Close(fd)
				continue
			}
			// the network we get from the initial fs.NetTCP is inaccurate and
			// does not distinguish between dual-stack and tcp6-only so we get
			// it from the socket directly.
			network, err := GetNetworkFromSock(fd)
			if err != nil {
				log.G(ctx).WithError(err).Error("getting network from sock")
				_ = unix.Close(fd)
				continue
			}

			if closeFD {
				_ = unix.Close(fd)
			} else {
				listeners[i].FD = os.NewFile(uintptr(fd), "")
				listeners[i].ownsFD = true
			}
			listeners[i].Network = network
			listeners[i].OrigFd = target
			listeners[i].HostPID = cpid
			inos[listener.Inode] = struct{}{}
		}
	}

	if len(listeners) == 0 {
		return nil, fmt.Errorf("%w: no sockets found", ErrExpectedListeningSockets)
	}
	return listeners, nil
}

// ContainerPids returns all pids in the cgroup of pid, including nested
// cgroups, sorted ascending.
func ContainerPids(pid int) ([]int, error) {
	group, err := cgroup2.PidGroupPath(pid)
	if err != nil {
		return nil, err
	}
	pids := []int{}
	err = filepath.WalkDir(filepath.Join(cgroupRoot, group), func(path string, d fs.DirEntry, err error) error {
		// nested cgroups can be removed while we walk
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if !d.IsDir() {
			return nil
		}
		procs, err := os.ReadFile(filepath.Join(path, "cgroup.procs"))
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		for _, f := range strings.Fields(string(procs)) {
			p, err := strconv.Atoi(f)
			if err != nil {
				return fmt.Errorf("parsing %s/cgroup.procs: %w", path, err)
			}
			pids = append(pids, p)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.Sort(pids)
	return pids, nil
}

// NSPid returns the pid of the host pid as seen from its own (innermost) pid
// namespace.
func NSPid(pid int) (int, error) {
	proc, err := procfs.NewProc(pid)
	if err != nil {
		return 0, err
	}
	status, err := proc.NewStatus()
	if err != nil {
		return 0, err
	}
	if len(status.NSpids) == 0 {
		return 0, fmt.Errorf("no NSpid for pid %d", pid)
	}
	return int(status.NSpids[len(status.NSpids)-1]), nil
}

// GetNetworkFromSock queries the socket fd to get the [Network] of the
// listening socket.
func GetNetworkFromSock(fd int) (Network, error) {
	domain, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_DOMAIN)
	if err != nil {
		return Network(""), err
	}
	if domain == unix.AF_INET6 {
		if v, err := unix.GetsockoptInt(fd, unix.IPPROTO_IPV6, unix.IPV6_V6ONLY); err == nil && v == 1 {
			return NetworkTCP6ONLY, nil
		}
		return NetworkTCPAny, nil
	}
	return NetworkTCP4, nil
}

// socketFdNum scans /proc/<pid>/fd for the fd number backing any of the
// socket inodes.
func socketFdNum(pid int, inodes []uint32) (int, error) {
	dir := fmt.Sprintf("/proc/%d/fd", pid)
	ents, err := os.ReadDir(dir)
	if err != nil {
		return 0, err
	}
	want := make(map[string]bool, len(inodes))
	for _, ino := range inodes {
		want[fmt.Sprintf("socket:[%d]", ino)] = true
	}
	for _, e := range ents {
		link, err := os.Readlink(filepath.Join(dir, e.Name()))
		if err != nil || !want[link] {
			continue
		}
		return strconv.Atoi(e.Name())
	}
	return 0, fmt.Errorf("no fd for socket inodes %v", inodes)
}
