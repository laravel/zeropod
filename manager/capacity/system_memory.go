package capacity

import (
	"bufio"
	"os"
	"strconv"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

type SystemMemoryTracker struct {
	Tracker
	memInfoPath  string
	reservations *reservations
}

// NewSystemMemoryTracker creates a [SystemMemoryTracker].
func NewSystemMemoryTracker(reg prometheus.Registerer, name string, opts ...TrackerOption) Tracker {
	cfg := &TrackerConfig{memInfoPath: "/proc/meminfo"}
	for _, opt := range opts {
		opt(cfg)
	}
	return &SystemMemoryTracker{
		Tracker:      NewNodeTracker(reg, name, opts...),
		memInfoPath:  cfg.memInfoPath,
		reservations: newReservations(cfg.reservationTTL),
	}
}

// Capacity gets the memory capacity from the total node memory.
func (m *SystemMemoryTracker) Capacity(name corev1.ResourceName) resource.Quantity {
	if name == corev1.ResourceMemory {
		return m.totalNodeMemory()
	}
	return m.Tracker.Capacity(name)
}

// Requested gets memory requests from the current system memory usage plus
// the memory reserved for admitted restores.
func (m *SystemMemoryTracker) Requested(name corev1.ResourceName, except RestoreKey) resource.Quantity {
	if name == corev1.ResourceMemory {
		return m.requestedNodeMemory(except)
	}
	return m.Tracker.Requested(name, except)
}

// SetCapacity sets the memory capacity to the total node memory.
func (m *SystemMemoryTracker) SetCapacity(name corev1.ResourceName, q resource.Quantity) {
	if name == corev1.ResourceMemory {
		q = m.totalNodeMemory()
	}
	m.Tracker.SetCapacity(name, q)
}

// SetRequested sets memory requests to the current system memory usage plus
// the memory reserved for admitted restores.
func (m *SystemMemoryTracker) SetRequested(name corev1.ResourceName, q resource.Quantity) {
	if name == corev1.ResourceMemory {
		q = m.requestedNodeMemory("")
	}
	m.Tracker.SetRequested(name, q)
}

// Reserve adds memory of an admitted restore to the requested memory until the
// reservation TTL expires. The restore only allocates its memory after being
// admitted, so without this every restore of a burst would be checked against
// the same system memory usage.
func (m *SystemMemoryTracker) Reserve(key RestoreKey, name corev1.ResourceName, q resource.Quantity) {
	if name == corev1.ResourceMemory {
		m.reservations.add(key, q.Value())
		return
	}
	m.Tracker.Reserve(key, name, q)
}

func (m *SystemMemoryTracker) UseCheckpointMemory() bool {
	return true
}

func (m *SystemMemoryTracker) totalNodeMemory() resource.Quantity {
	memStats, err := sysMemoryStats(m.memInfoPath)
	if err != nil {
		return resource.Quantity{}
	}
	return *resource.NewQuantity(int64(memStats.totalBytes), resource.BinarySI)
}

func (m *SystemMemoryTracker) requestedNodeMemory(except RestoreKey) resource.Quantity {
	memStats, err := sysMemoryStats(m.memInfoPath)
	if err != nil {
		return resource.Quantity{}
	}
	return *resource.NewQuantity(int64(memStats.usedBytes)+m.reservations.totalExcept(except), resource.BinarySI)
}

type sysMemory struct {
	totalBytes     uint64
	availableBytes uint64
	usedBytes      uint64
}

func sysMemoryStats(path string) (*sysMemory, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	//nolint:errcheck
	defer file.Close()

	var memTotal, memAvailable uint64
	scanner := bufio.NewScanner(file)

	for scanner.Scan() {
		line := scanner.Text()
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}

		key := strings.TrimSuffix(fields[0], ":")
		val, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			continue
		}

		switch key {
		case "MemTotal":
			memTotal = val * 1024
		case "MemAvailable":
			memAvailable = val * 1024
		}

		if memTotal > 0 && memAvailable > 0 {
			break
		}
	}

	if err := scanner.Err(); err != nil {
		return nil, err
	}

	return &sysMemory{
		totalBytes:     memTotal,
		availableBytes: memAvailable,
		usedBytes:      memTotal - memAvailable,
	}, nil
}
