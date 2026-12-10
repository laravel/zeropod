package shim

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/laravel/zeropod/activator"
	"github.com/prometheus/procfs"
)

const (
	procPath     = "/proc"
	childrenFile = "children"
	taskDir      = "task"
)

// listeningPortsDeep finds all ports of the pid that are in listen state of the
// supplied process and all child processes. It finds both, ipv4 and ipv6
// sockets.
func listeningPortsDeep(pid int) ([]uint16, error) {
	children, err := findChildren(pid)
	if err != nil {
		return nil, fmt.Errorf("finding child pids: %w", err)
	}
	socks, err := activator.ListeningSockets(pid)
	if err != nil {
		return nil, err
	}

	// use a map to eliminate duplicates
	portMap := map[uint16]struct{}{}
	for _, pid := range append([]int{pid}, children...) {
		inos, err := inodes(pid)
		if err != nil {
			return nil, err
		}
		for _, sock := range socks {
			if _, ok := inos[uint64(sock.INode)]; ok {
				portMap[sock.ID.SourcePort] = struct{}{}
			}
		}
	}
	return slices.Collect(maps.Keys(portMap)), nil
}

// listeningPortReady looks for listening ports of the pid process tree matching
// the supplied port. It retries with a backoff returning after roughly 5s.
func listeningPortReady(pid int, port uint16) {
	exp := 1.0
	for range 8 {
		ports, err := listeningPortsDeep(pid)
		if err == nil && slices.Contains(ports, port) {
			return
		}
		time.Sleep(time.Duration(20*exp) * time.Millisecond)
		exp *= 2.0
	}
}

func inodes(pid int) (map[uint64]struct{}, error) {
	fs, err := procfs.NewFS(procPath)
	if err != nil {
		return nil, err
	}

	proc, err := fs.Proc(pid)
	if err != nil {
		return nil, err
	}

	fdInfos, err := proc.FileDescriptorsInfo()
	if err != nil {
		return nil, err
	}

	inodes := map[uint64]struct{}{}
	for _, fdInfo := range fdInfos {
		inode, err := strconv.ParseUint(fdInfo.Ino, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("unable to parse inode to uint: %w", err)
		}
		inodes[inode] = struct{}{}
	}

	return inodes, nil
}

// findChildren uses the procfs to find all child tasks of the supplied
// process and returns their pids if any are found.
func findChildren(pid int) ([]int, error) {
	taskPath := filepath.Join(procPath, strconv.Itoa(pid), taskDir)
	tasks, err := os.ReadDir(taskPath)
	if err != nil {
		return nil, fmt.Errorf("listing tasks dir: %w", err)
	}

	pids := []int{}
	for _, task := range tasks {
		f, err := os.ReadFile(filepath.Join(taskPath, task.Name(), childrenFile))
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, fmt.Errorf("reading children file: %w", err)
		}

		spl := strings.Split(string(f), " ")
		if len(spl) < 2 {
			continue
		}

		for _, strPID := range spl {
			pid, err := strconv.Atoi(strPID)
			if err != nil {
				continue
			}
			pids = append(pids, pid)
		}
	}

	return pids, nil
}
