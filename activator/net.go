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
	"github.com/containernetworking/plugins/pkg/ns"
	"github.com/prometheus/procfs"
	"github.com/vishvananda/netlink"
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

// ListeningSockets returns the listening TCP sockets in the netns of pid.
func ListeningSockets(pid int) ([]*netlink.Socket, error) {
	nn, err := ns.GetNS(fmt.Sprintf("/proc/%d/ns/net", pid))
	if err != nil {
		return nil, err
	}
	//nolint:errcheck
	defer nn.Close()
	// the netlink socket stays in the netns it was created in
	var h *netlink.Handle
	if err := nn.Do(func(ns.NetNS) error {
		h, err = netlink.NewHandle(unix.NETLINK_INET_DIAG)
		return err
	}); err != nil {
		return nil, err
	}
	defer h.Close()

	listening := []*netlink.Socket{}
	for _, family := range []uint8{unix.AF_INET, unix.AF_INET6} {
		socks, err := h.SocketDiagTCP(family)
		if err != nil {
			return nil, fmt.Errorf("sock_diag: %w", err)
		}
		for _, sock := range socks {
			if sock.State == netlink.TCP_LISTEN {
				listening = append(listening, sock)
			}
		}
	}
	return listening, nil
}

// GetListenersOfPID gets all [Listeners] in the network namespace of pid and
// resolves their fds in the container of pid.
func GetListenersOfPID(ctx context.Context, pid int) (Listeners, error) {
	return getListenersOfPID(ctx, pid, true, nil)
}

// GetListenersOfPIDWithFD gets the [Listeners] on ports in the network
// namespace of pid and resolves their fds in the container of pid. All ports
// are considered if ports is empty. It's the callers responsibility to close
// the returned listener FDs.
func GetListenersOfPIDWithFD(ctx context.Context, pid int, ports []uint16, ignoredInodes ...uint64) (Listeners, error) {
	return getListenersOfPID(ctx, pid, false, ports, ignoredInodes...)
}

func getListenersOfPID(ctx context.Context, pid int, closeFD bool, ports []uint16, ignoredInodes ...uint64) (Listeners, error) {
	socks, err := ListeningSockets(pid)
	if err != nil {
		return nil, err
	}
	listeners := Listeners{}
	for _, sock := range socks {
		if slices.Contains(ignoredInodes, uint64(sock.INode)) {
			continue
		}
		if len(ports) > 0 && !slices.Contains(ports, sock.ID.SourcePort) {
			continue
		}
		network := NetworkTCPAny
		if sock.Family == unix.AF_INET {
			network = NetworkTCP4
		}
		listeners = append(listeners, Listener{
			Port:    sock.ID.SourcePort,
			Network: network,
			Inode:   sock.INode,
			UID:     uint64(sock.UID),
		})
	}
	if len(listeners) == 0 {
		return nil, fmt.Errorf("%w: no sockets found", ErrExpectedListeningSockets)
	}

	pids, err := ContainerPids(pid)
	if err != nil {
		return nil, err
	}

	// fd link target of each listener still to be found -> listener index
	remaining := make(map[string]int, len(listeners))
	for i, l := range listeners {
		remaining[fmt.Sprintf("socket:[%d]", l.Inode)] = i
	}
	for _, cpid := range pids {
		if len(remaining) == 0 {
			break
		}
		found, err := socketFds(cpid, remaining)
		if err != nil {
			log.G(ctx).WithError(err).Debug("getting socket fds")
			continue
		}
		if len(found) == 0 {
			continue
		}
		pidfd, err := unix.PidfdOpen(cpid, 0)
		if err != nil {
			log.G(ctx).WithError(err).Debug("pidfdopen")
			continue
		}
		for link, target := range found {
			i := remaining[link]
			fd, network, err := takeListenerFd(pidfd, target, listeners[i].Port)
			if err != nil {
				log.G(ctx).WithError(err).Debugf("taking fd %d of pid %d", target, cpid)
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
			delete(remaining, link)
		}
		_ = unix.Close(pidfd)
	}
	return listeners, nil
}

// takeListenerFd duplicates fd target of the process behind pidfd and checks
// that it's a socket listening on port.
func takeListenerFd(pidfd, target int, port uint16) (int, Network, error) {
	fd, err := unix.PidfdGetfd(pidfd, target, 0)
	if err != nil {
		return 0, "", fmt.Errorf("pidfd_getfd: %w", err)
	}
	sockaddr, err := unix.Getsockname(fd)
	if err != nil {
		_ = unix.Close(fd)
		return 0, "", fmt.Errorf("getsockname: %w", err)
	}
	var sockPort int
	switch sa := sockaddr.(type) {
	case *unix.SockaddrInet4:
		sockPort = sa.Port
	case *unix.SockaddrInet6:
		sockPort = sa.Port
	}
	if uint16(sockPort) != port {
		_ = unix.Close(fd)
		return 0, "", fmt.Errorf("port mismatch: got %d, want %d", sockPort, port)
	}
	// the socket listing does not distinguish between dual-stack and
	// tcp6-only so we get the network from the socket directly.
	network, err := GetNetworkFromSock(fd)
	if err != nil {
		_ = unix.Close(fd)
		return 0, "", fmt.Errorf("getting network from sock: %w", err)
	}
	return fd, network, nil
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
		for f := range strings.FieldsSeq(string(procs)) {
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

// socketFds scans /proc/<pid>/fd once and returns the fd number of each link
// target in want that the process has open.
func socketFds(pid int, want map[string]int) (map[string]int, error) {
	dir := fmt.Sprintf("/proc/%d/fd", pid)
	f, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	names, err := f.Readdirnames(-1)
	_ = f.Close()
	if err != nil {
		return nil, err
	}
	found := map[string]int{}
	for _, name := range names {
		link, err := os.Readlink(filepath.Join(dir, name))
		if err != nil {
			continue
		}
		if _, ok := want[link]; !ok {
			continue
		}
		fd, err := strconv.Atoi(name)
		if err != nil {
			continue
		}
		found[link] = fd
		if len(found) == len(want) {
			break
		}
	}
	return found, nil
}
