// Package capacity implements a tracker for node resource capacity.
package capacity

import (
	"slices"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	TaintKey         = "zeropod.ctrox.dev/at-capacity"
	MinTaintDuration = time.Minute

	metricsNamespace    = "zeropod"
	MetricNodeCapacity  = "node_capacity"
	MetricNodeRequested = "node_requested"
	MetricNodeEvictions = "node_evictions"

	labelNode     = "node"
	labelResource = "resource"
)

// RestoreKey identifies a container within a particular pod lifetime.
type RestoreKey string

func NewRestoreKey(pod *corev1.Pod, container string) RestoreKey {
	return RestoreKey(string(pod.UID) + "/" + container)
}

type Tracker interface {
	Capacity(name corev1.ResourceName) resource.Quantity
	// Requested includes active reservations except the one held by except. An empty key includes all.
	Requested(name corev1.ResourceName, except RestoreKey) resource.Quantity
	SetCapacity(name corev1.ResourceName, q resource.Quantity)
	SetRequested(name corev1.ResourceName, q resource.Quantity)
	// Reserve marks q as requested by a restore that has been admitted but
	// might not be reflected in Requested yet, replacing any prior reservation for key.
	Reserve(key RestoreKey, name corev1.ResourceName, q resource.Quantity)
	Threshold(name corev1.ResourceName) float64
	IncEvicted()
	UseCheckpointMemory() bool
}

type NodeTracker struct {
	name            string
	capacity        corev1.ResourceList
	requested       corev1.ResourceList
	cpuThreshold    float64
	memoryThreshold float64
	mu              sync.RWMutex
	metrics         metrics
}

type metrics struct {
	capacity  *prometheus.GaugeVec
	requested *prometheus.GaugeVec
	evicted   *prometheus.CounterVec
}

// Capacity returns the node capacity for the [corev1.ResourceName].
func (c *NodeTracker) Capacity(name corev1.ResourceName) resource.Quantity {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.capacity[name]
}

// Requested returns the node requested resources for the [corev1.ResourceName].
func (c *NodeTracker) Requested(name corev1.ResourceName, except RestoreKey) resource.Quantity {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.requested[name]
}

// SetCapacity sets the resource capacity of a node.
func (c *NodeTracker) SetCapacity(name corev1.ResourceName, q resource.Quantity) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.metrics.capacity.With(c.metricLabels(name.String())).Set(q.AsApproximateFloat64())
	c.capacity[name] = q
}

// SetRequested sets the requested resources of a node.
func (c *NodeTracker) SetRequested(name corev1.ResourceName, q resource.Quantity) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.metrics.requested.With(c.metricLabels(name.String())).Set(q.AsApproximateFloat64())
	c.requested[name] = q
}

// Reserve is a no-op as the requested resources are based on pod requests,
// which already include pods that are being restored.
func (c *NodeTracker) Reserve(key RestoreKey, name corev1.ResourceName, q resource.Quantity) {}

func (c *NodeTracker) IncEvicted() {
	c.metrics.evicted.With(prometheus.Labels{labelNode: c.name}).Inc()
}

// Threshold where capacity eviction starts.
func (c *NodeTracker) Threshold(name corev1.ResourceName) float64 {
	switch name {
	case corev1.ResourceCPU:
		return c.cpuThreshold
	case corev1.ResourceMemory:
		return c.memoryThreshold
	default:
		return 0
	}
}

func (c *NodeTracker) UseCheckpointMemory() bool {
	return false
}

func (c *NodeTracker) metricLabels(resource string) prometheus.Labels {
	return prometheus.Labels{labelNode: c.name, labelResource: resource}
}

type TrackerConfig struct {
	cpuThreshold    float64
	memoryThreshold float64
	reservationTTL  time.Duration
	memInfoPath     string
}

type TrackerOption func(cfg *TrackerConfig)

func CPUThreshold(threshold float64) TrackerOption {
	return func(cfg *TrackerConfig) {
		cfg.cpuThreshold = threshold
	}
}

func MemoryThreshold(threshold float64) TrackerOption {
	return func(cfg *TrackerConfig) {
		cfg.memoryThreshold = threshold
	}
}

// ReservationTTL sets how long the memory of an admitted restore is added to
// the requested memory before it is expected to show up in the system memory
// usage. Only used by the [SystemMemoryTracker].
func ReservationTTL(ttl time.Duration) TrackerOption {
	return func(cfg *TrackerConfig) {
		cfg.reservationTTL = ttl
	}
}

// MemInfoPath overrides the path of the meminfo file. Only used by the
// [SystemMemoryTracker].
func MemInfoPath(path string) TrackerOption {
	return func(cfg *TrackerConfig) {
		cfg.memInfoPath = path
	}
}

// NewNodeTracker creates a [NodeTracker].
func NewNodeTracker(reg prometheus.Registerer, name string, opts ...TrackerOption) Tracker {
	cfg := &TrackerConfig{}
	for _, opt := range opts {
		opt(cfg)
	}
	return &NodeTracker{
		name:            name,
		capacity:        corev1.ResourceList{},
		requested:       corev1.ResourceList{},
		cpuThreshold:    cfg.cpuThreshold,
		memoryThreshold: cfg.memoryThreshold,
		mu:              sync.RWMutex{},
		metrics: metrics{
			capacity: promauto.With(reg).NewGaugeVec(prometheus.GaugeOpts{
				Namespace: metricsNamespace,
				Name:      MetricNodeCapacity,
				Help:      "Node resource capacity.",
			}, []string{labelNode, labelResource}),
			requested: promauto.With(reg).NewGaugeVec(prometheus.GaugeOpts{
				Namespace: metricsNamespace,
				Name:      MetricNodeRequested,
				Help:      "Node resources requested.",
			}, []string{labelNode, labelResource}),
			evicted: promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
				Namespace: metricsNamespace,
				Name:      MetricNodeEvictions,
				Help:      "Counts node capacity evictions.",
			}, []string{labelNode}),
		},
	}
}

// AddTaint taints the node to not be used for scheduling if not already the case.
func AddTaint(node *corev1.Node) bool {
	if slices.ContainsFunc(node.Spec.Taints, func(t corev1.Taint) bool {
		return t.Key == TaintKey
	}) {
		return false
	}
	node.Spec.Taints = append(node.Spec.Taints, corev1.Taint{
		Key:       TaintKey,
		Effect:    corev1.TaintEffectNoSchedule,
		TimeAdded: new(metav1.Now()),
	})
	return true
}

// HasTaint checks for an existing taint and returns the time added if true.
func HasTaint(node *corev1.Node) (bool, time.Time) {
	var taintAdded time.Time
	if slices.ContainsFunc(node.Spec.Taints, func(t corev1.Taint) bool {
		ok := t.Key == TaintKey
		if ok && t.TimeAdded != nil {
			taintAdded = t.TimeAdded.Time
		}
		return ok
	}) {
		return true, taintAdded
	}
	return false, taintAdded
}

// RemoveTaint removes the taint from the node.
func RemoveTaint(node *corev1.Node) {
	node.Spec.Taints = slices.DeleteFunc(node.Spec.Taints, func(t corev1.Taint) bool {
		return t.Key == TaintKey
	})
}

// CmpThreshold returns 0 if requested is equal to capacity, -1 if the requested is less
// than capacity, or 1 if the requested is greater than capacity. Note that
// capacity will be multiplied by the [Tracker] threshold.
func CmpThreshold(cap Tracker, name corev1.ResourceName, requested resource.Quantity) int {
	return requested.Cmp(multiplyQuantity(cap.Capacity(name), cap.Threshold(name)))
}

func multiplyQuantity(q resource.Quantity, factor float64) resource.Quantity {
	newMilli := int64(float64(q.MilliValue()) * factor)
	return *resource.NewMilliQuantity(newMilli, q.Format)
}
