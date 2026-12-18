// Package node provides the node RPC service to facilitate live migrations.
package node

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/checkpoint-restore/go-criu/v8/stats"
	"github.com/containerd/containerd/v2/pkg/shim"
	"github.com/containerd/ttrpc"
	nodev1 "github.com/laravel/zeropod/api/node/v1"
	v1 "github.com/laravel/zeropod/api/runtime/v1"
	shimv1 "github.com/laravel/zeropod/api/shim/v1"
	"github.com/laravel/zeropod/manager"
	"github.com/laravel/zeropod/manager/capacity"
	"github.com/laravel/zeropod/manager/image"
	"github.com/laravel/zeropod/manager/nodekey"
	corev1 "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	ImagePathKey       = "image_path"
	ImageIDKey         = "image_id"
	ImageServerHostKey = "image_server_host"
	ImageServerPortKey = "image_server_port"
	PageServerHostKey  = "page_server_host"
	PageServerPortKey  = "page_server_port"
	CriuBin            = "/bin/criu"
	caCertFile         = "/tls/ca.crt"
	caKeyFile          = "/tls/ca.key"
)

var (
	ErrLiveMigrationNotSupported = errors.New("live migration is not supported on this node")
	errEmptyRequests             = errors.New("container has empty requests")
	errMigrationFailed           = errors.New("migration is set to failed")
)

func nodeSocketAddress() string {
	return fmt.Sprintf("unix://%s", nodev1.SocketPath)
}

type Server struct {
	unixListener *net.UnixListener
	ttrpc        *ttrpc.Server
	image        *image.ImageService
	kube         client.Client
	log          *slog.Logger
}

type Timeouts struct {
	MigrationClaim,
	MigrationReady,
	MigrationServers,
	EvictionTimeout,
	PagesTransfer time.Duration
}

var DefaultTimeouts = Timeouts{
	MigrationClaim:   10 * time.Second,
	MigrationReady:   5 * time.Minute,
	MigrationServers: 10 * time.Second,
	EvictionTimeout:  time.Minute,
	PagesTransfer:    5 * time.Minute,
}

// ServerOption is used for functional opts on the node server.
type ServerOption func(*nodeService)

func ServerTimeouts(timeouts Timeouts) ServerOption {
	return func(ns *nodeService) {
		ns.timeouts = timeouts
	}
}

func CapacityTracker(cap capacity.Tracker) ServerOption {
	return func(ns *nodeService) {
		ns.cap = cap
	}
}

// DenyDeletionRestore denies restoring containers of pods that are already
// being deleted.
func DenyDeletionRestore(deny bool) ServerOption {
	return func(ns *nodeService) {
		ns.denyDeletionRestore = deny
	}
}

// NewServer starts a node server with two listeners:
// * Unix socket serving ttrpc for the shims to connect to it locally
// * TCP+TLS socket serving the gRPC image service to allow the other node
// instances to pull images
func NewServer(addr string, kube client.Client, log *slog.Logger, opts ...ServerOption) (*Server, error) {
	host, ok := os.LookupEnv(nodev1.PodIPEnvKey)
	if !ok {
		return nil, fmt.Errorf("could not find host, env POD_IP is not set")
	}

	nodeName, ok := os.LookupEnv(nodev1.NodeNameEnvKey)
	if !ok {
		return nil, fmt.Errorf("could not find node name, env NODE_NAME is not set")
	}

	tlsConfig, pin, err := initTLS(host)
	if err != nil {
		return nil, fmt.Errorf("initializing TLS certificates: %w", err)
	}

	ns := &nodeService{
		kube:          kube,
		log:           log.With("node", nodeName),
		host:          host,
		nodeName:      nodeName,
		tlsConfig:     tlsConfig,
		imageClient:   image.NewClient(tlsConfig),
		pageServerTLS: true,
		timeouts:      DefaultTimeouts,
		cap:           capacity.NewNoopTracker(),
	}
	for _, opt := range opts {
		opt(ns)
	}

	publishCtx, cancel := context.WithTimeout(context.Background(), publishTimeout)
	defer cancel()
	if err := nodekey.Publish(publishCtx, kube, nodeName, pin); err != nil {
		return nil, fmt.Errorf("publishing node key: %w", err)
	}
	log.Info("published node key", "pin", pin)

	imageService, err := image.NewImageService(log, tlsConfig, nodeName, addr, ns.authorizeMigrationPeer)
	if err != nil {
		return nil, fmt.Errorf("creating image service: %w", err)
	}
	ns.imageServicePort = imageService.Port()

	unixListener, err := setupUnixListener()
	if err != nil {
		return nil, fmt.Errorf("setting up unix listener: %w", err)
	}

	s, err := ttrpc.NewServer()
	if err != nil {
		return nil, fmt.Errorf("failed to create ttrpc server: %w", err)
	}

	ns.liveMigrationSupported = true
	if err := checkLazyPages(); err != nil {
		log.Warn("lazy pages check failed", "error", err)
		ns.liveMigrationSupported = false
	}
	nodev1.RegisterNodeService(s, ns)

	log.Info("new node server",
		"name", nodeName,
		"live_migration_supported", ns.liveMigrationSupported,
		"deny_deletion_restore", ns.denyDeletionRestore,
		"capacity_tracker", reflect.TypeOf(ns.cap).String(),
		"eviction_threshold_cpu", ns.cap.Threshold(corev1.ResourceCPU),
		"eviction_threshold_memory", ns.cap.Threshold(corev1.ResourceMemory),
	)
	return &Server{
		ttrpc:        s,
		image:        imageService,
		unixListener: unixListener,
		kube:         kube,
		log:          log,
	}, nil
}

func setupUnixListener() (*net.UnixListener, error) {
	socket := nodeSocketAddress()
	unixListener, err := shim.NewSocket(socket)
	if err != nil {
		if !shim.SocketEaddrinuse(err) {
			return nil, fmt.Errorf("listening to socket: %w", err)
		}

		if shim.CanConnect(socket) {
			return nil, fmt.Errorf("shim socket already exists, skipping server start")
		}

		if err := shim.RemoveSocket(socket); err != nil {
			return nil, fmt.Errorf("removing pre-existing socket: %w", err)
		}

		unixListener, err = shim.NewSocket(socket)
		if err != nil {
			return nil, fmt.Errorf("failed to create shim listener: %w", err)
		}
	}

	// write socket address to filesystem
	if err := shimv1.WriteAddress("shim_address", socket); err != nil {
		return nil, fmt.Errorf("failed to write shim address: %w", err)
	}

	return unixListener, nil
}

func (s *Server) Start(ctx context.Context) {
	defer func() {
		_ = s.ttrpc.Close()
		_ = s.unixListener.Close()
		_ = os.Remove(nodeSocketAddress())
	}()
	go func() {
		if err := s.ttrpc.Serve(ctx, s.unixListener); err != nil {
			s.log.Error("serving ttrpc unix listener", "error", err)
		}
	}()
	go s.image.Start(ctx)

	s.log.Info("starting node server", "unix", s.unixListener.Addr())

	<-ctx.Done()
	s.log.Info("stopping node server")
}

// nodeService is a central RPC service running once per zeropod-node. It
// facilitates pod migration requests.
type nodeService struct {
	kube                   client.Client
	log                    *slog.Logger
	host                   string
	nodeName               string
	tlsConfig              *tls.Config
	imageClient            *image.Client
	imageServicePort       int
	pageServerTLS          bool
	liveMigrationSupported bool
	timeouts               Timeouts
	cap                    capacity.Tracker
	evicted                evictedPods
	denyDeletionRestore    bool
	admitMu                sync.Mutex
}

// evictedPods keeps track of pods that have been evicted by this node. This is
// needed as the pod in the client cache might not reflect the deletion yet.
type evictedPods struct {
	mu   sync.Mutex
	pods map[types.UID]time.Time
}

// add marks the pod as evicted and returns true if it was not already being
// evicted. Entries older than ttl are pruned.
func (e *evictedPods) add(pod *corev1.Pod, ttl time.Duration) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.pods == nil {
		e.pods = map[types.UID]time.Time{}
	}
	for id, evictedAt := range e.pods {
		if time.Since(evictedAt) > ttl {
			delete(e.pods, id)
		}
	}
	if _, ok := e.pods[pod.UID]; ok {
		return false
	}
	e.pods[pod.UID] = time.Now()
	return true
}

// contains returns true if the pod has been evicted within ttl.
func (e *evictedPods) contains(pod *corev1.Pod, ttl time.Duration) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	evictedAt, ok := e.pods[pod.UID]
	return ok && time.Since(evictedAt) <= ttl
}

var findMigrationBackoff = wait.Backoff{
	Steps:    10,
	Duration: 50 * time.Millisecond,
	Factor:   1.0,
	Jitter:   0.1,
}

// RestoreCapacity checks if the node has enough capacity to restore the
// container in the request. If the node is at capacity, the pod is evicted.
func (ns *nodeService) RestoreCapacity(ctx context.Context, req *nodev1.RestoreCapacityRequest) (*nodev1.RestoreCapacityResponse, error) {
	log := ns.log.With("pod_name", req.PodInfo.Name,
		"namespace", req.PodInfo.Namespace,
		"container_name", req.PodInfo.ContainerName)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      req.PodInfo.Name,
			Namespace: req.PodInfo.Namespace,
		},
	}
	if err := ns.kube.Get(ctx, client.ObjectKeyFromObject(pod), pod); err != nil {
		return nil, err
	}
	if ns.denyDeletionRestore && !pod.DeletionTimestamp.IsZero() {
		log.Info("pod is already being deleted, denying restore")
		return ns.evictPod(ctx, req, pod)
	}
	if ns.evicted.contains(pod, ns.timeouts.EvictionTimeout) {
		log.Info("pod is already being evicted, denying restore")
		return ns.evictPod(ctx, req, pod)
	}
	res, err := getContainerResources(pod, req.PodInfo.ContainerName)
	if err != nil {
		if errors.Is(err, errEmptyRequests) {
			log.Debug("allowing container with empty requests")
			return &nodev1.RestoreCapacityResponse{Allowed: true}, nil
		}
		log.Error("getting container resources", "error", err)
		return &nodev1.RestoreCapacityResponse{Allowed: true}, fmt.Errorf("getting container requests: %w", err)
	}

	if ns.cap.UseCheckpointMemory() && req.CheckpointMemoryBytes != 0 {
		res[corev1.ResourceMemory] = *resource.NewQuantity(int64(req.CheckpointMemoryBytes), resource.BinarySI)
	}

	log.Debug("container resources", "cpu", res.Cpu(), "mem", res.Memory(), "use_checkpoint_memory", ns.cap.UseCheckpointMemory())
	key := capacity.NewRestoreKey(pod, req.PodInfo.ContainerName)
	if ns.admitRestore(key, res) {
		log.Debug("node has enough capacity to restore",
			"cpu", ns.cap.Capacity(corev1.ResourceCPU),
			"mem", ns.cap.Capacity(corev1.ResourceMemory),
		)
		return &nodev1.RestoreCapacityResponse{Allowed: true}, nil
	}
	return ns.evictPod(ctx, req, pod)
}

func (ns *nodeService) evictPod(ctx context.Context, req *nodev1.RestoreCapacityRequest, pod *corev1.Pod) (*nodev1.RestoreCapacityResponse, error) {
	log := ns.log.With("pod_name", req.PodInfo.Name,
		"namespace", req.PodInfo.Namespace,
		"container_name", req.PodInfo.ContainerName)

	if err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		node := &corev1.Node{}
		if err := ns.kube.Get(ctx, types.NamespacedName{Name: ns.nodeName}, node); err != nil {
			return err
		}
		if needsUpdate := capacity.AddTaint(node); needsUpdate {
			return ns.kube.Update(ctx, node)
		}
		return nil
	}); err != nil {
		log.Error("tainting node", "error", err)
		return &nodev1.RestoreCapacityResponse{Allowed: true}, fmt.Errorf("evicting pod: tainting node: %w", err)
	}
	// checked before deleting as we don't want to count pods that were already
	// being deleted by someone else as evictions.
	alreadyDeleting := !pod.DeletionTimestamp.IsZero()
	if err := ns.kube.Delete(ctx, pod); err != nil {
		log.Error("deleting pod", "error", err)
		return &nodev1.RestoreCapacityResponse{Allowed: true}, fmt.Errorf("evicting pod: %w", err)
	}
	if firstEviction := ns.evicted.add(pod, ns.timeouts.EvictionTimeout); firstEviction && !alreadyDeleting {
		ns.cap.IncEvicted()
	}
	if !shimv1.AnyMigrationEnabled(pod.Annotations) {
		return &nodev1.RestoreCapacityResponse{
			Allowed: false,
		}, nil
	}
	migration := &v1.Migration{
		ObjectMeta: metav1.ObjectMeta{
			Name:      req.PodInfo.Name,
			Namespace: req.PodInfo.Namespace,
		},
	}
	// wait for the migration to have target pod IP
	pCtx, cancel := context.WithTimeout(ctx, ns.timeouts.EvictionTimeout)
	defer cancel()
	log.Info("eviction waiting for migration target pod IP")
	if err := pollUntilContextCancel(pCtx, func(ctx context.Context) (bool, error) {
		if err := ns.kube.Get(ctx, client.ObjectKeyFromObject(migration), migration); err != nil {
			if kerrors.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		if migration.Spec.TargetPodIP != "" {
			return true, nil
		}
		if migrationFinal(migration, req.PodInfo.ContainerName) {
			log.Info("migration is final without target pod IP, stopping wait")
			return true, nil
		}
		return false, nil
	}); err != nil {
		// although we failed to get a target IP, the pod has already been
		// evicted we should still tell in the response that the restore was
		// denied.
		log.Error("waiting for target pod IP failed", "name", migration.Name, "error", err)
		// The target pod might never get an IP. Failing the migration stops
		// everything on this node from waiting on the target so the pod can
		// terminate, and the target starts from scratch.
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			names := []string{}
			for _, container := range migration.Spec.Containers {
				names = append(names, container.Name)
			}
			if err := ns.setMigrationFailed(ctx, migration, names...); err != nil {
				log.Error("setting migration to failed", "name", migration.Name, "error", err)
			} else {
				log.Info("set migration to failed as target pod IP is not set", "name", migration.Name)
			}
		}
	}
	return &nodev1.RestoreCapacityResponse{
		Allowed:      false,
		RedirectAddr: migration.Spec.TargetPodIP,
	}, nil
}

func getContainerResources(pod *corev1.Pod, containerName string) (corev1.ResourceList, error) {
	c := corev1.Container{}
	for _, container := range pod.Spec.Containers {
		if container.Name == containerName {
			c = container
		}
	}
	if c.Resources.Requests == nil {
		return nil, fmt.Errorf("%w: %s", errEmptyRequests, containerName)
	}
	res, err := manager.InitialRequests(c, pod.Annotations)
	if err != nil {
		return nil, fmt.Errorf("checking initial requests: %w", err)
	}
	return res, nil
}

// admitRestore checks if the node has capacity for res and if so, reserves
// the memory of the restore.
func (ns *nodeService) admitRestore(key capacity.RestoreKey, res corev1.ResourceList) bool {
	ns.admitMu.Lock()
	defer ns.admitMu.Unlock()
	if !ns.hasCapacity(key, res) {
		return false
	}
	ns.cap.Reserve(key, corev1.ResourceMemory, *res.Memory())
	return true
}

func (ns *nodeService) hasCapacity(key capacity.RestoreKey, res corev1.ResourceList) bool {
	cpuRequested, memRequested := res.Cpu(), res.Memory()
	cpuRequested.Add(ns.cap.Requested(corev1.ResourceCPU, key))
	memRequested.Add(ns.cap.Requested(corev1.ResourceMemory, key))
	cpuCap := ns.cap.Capacity(corev1.ResourceCPU)
	memCap := ns.cap.Capacity(corev1.ResourceMemory)
	// the capacity might be uninitialized on a fresh node, we can assume that
	// an empty node has enough capacity.
	if cpuCap.IsZero() || memCap.IsZero() {
		return true
	}

	if capacity.CmpThreshold(ns.cap, corev1.ResourceCPU, *cpuRequested) > 0 {
		ns.log.Info("capacity: not enough cpu",
			"cap", cpuCap.String(),
			"total_req", cpuRequested.String(),
			"container_req", res.Cpu().String(),
			"threshold", ns.cap.Threshold(corev1.ResourceCPU),
		)
		return false
	}
	if capacity.CmpThreshold(ns.cap, corev1.ResourceMemory, *memRequested) > 0 {
		ns.log.Info("capacity: not enough memory",
			"cap", memCap.String(),
			"total_req", memRequested.String(),
			"container_req", res.Memory().String(),
			"threshold", ns.cap.Threshold(corev1.ResourceMemory),
		)
		return false
	}
	return true
}

func (ns *nodeService) Restore(ctx context.Context, req *nodev1.RestoreRequest) (*nodev1.RestoreResponse, error) {
	log := ns.log.With("pod_name", req.PodInfo.Name,
		"namespace", req.PodInfo.Namespace,
		"container_name", req.PodInfo.ContainerName)
	log.Info("got restore request")

	pod := &corev1.Pod{}
	nsName := types.NamespacedName{
		Name:      req.PodInfo.Name,
		Namespace: req.PodInfo.Namespace,
	}
	if err := ns.kube.Get(ctx, nsName, pod); err != nil {
		return nil, err
	}

	migration, err := ns.findMatchingMigration(ctx, pod)
	if err != nil {
		log.Error("timeout waiting for matching migration", "error", err)
		return nil, fmt.Errorf("timeout waiting for matching migration: %w", err)
	}
	log.Info("found matching migration", "name", migration.Name)
	if migrationFailed(migration, req.PodInfo.ContainerName) {
		log.Warn("matching migration is set to failed, aborting restore")
		return nil, fmt.Errorf("matching migration is set to failed")
	}

	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		migration.Spec.RestoreReady = true
		migration.Spec.TargetPodIP = req.PodInfo.Ip
		return ns.kube.Update(ctx, migration)
	}); err != nil {
		log.Error("updating migration to be ready for restore failed", "error", err)
		return nil, fmt.Errorf("unable to update migration to be ready for restore: %w", err)
	}
	log.Info("updated migration to be ready for restore", "name", migration.Name)

	// wait for the page server to be set by the evac
	container := v1.MigrationContainer{}
	pCtx, cancel := context.WithTimeout(ctx, ns.timeouts.MigrationServers)
	defer cancel()
	if err := pollUntilContextCancel(pCtx, func(ctx context.Context) (bool, error) {
		if err := ns.kube.Get(ctx, client.ObjectKeyFromObject(migration), migration); err != nil {
			return false, err
		}
		if migrationFailed(migration, req.PodInfo.ContainerName) {
			return true, nil
		}

		for _, ctr := range migration.Spec.Containers {
			if ctr.Name == req.PodInfo.ContainerName {
				if (migration.Spec.LiveMigration && ctr.PageServer != nil && ctr.ImageServer != nil) ||
					ctr.ImageServer != nil {
					container = ctr
					return true, nil
				}
			}
		}
		return false, nil
	}); err != nil {
		_ = ns.setMigrationFailed(ctx, migration, req.PodInfo.ContainerName)
		log.Error("migration servers unset", "container_name", req.PodInfo.ContainerName)
		return nil, fmt.Errorf("migration servers are not set on migration: %s", migration.Name)
	}

	if migrationFailed(migration, req.PodInfo.ContainerName) {
		log.Warn("matching migration is set to failed, aborting restore")
		return nil, fmt.Errorf("matching migration is set to failed")
	}

	log.Info("done waiting for migration servers", "container_name", req.PodInfo.ContainerName)

	// the image and page servers have to present the key published by the
	// source node.
	sourcePin, err := nodekey.Get(ctx, ns.kube, migration.Spec.SourceNode)
	if err != nil {
		_ = ns.setMigrationFailed(ctx, migration, req.PodInfo.ContainerName)
		log.Error("getting key of source node", "error", err)
		return nil, fmt.Errorf("getting key of source node: %w", err)
	}

	if !ns.local(container.ImageServer.Host) {
		log.Info("pulling image as it's not local",
			"remote_host", container.ImageServer.Host, "remote_port", container.ImageServer.Port)
		pullStats, err := ns.imageClient.Pull(ctx, container.ImageServer.Address(), sourcePin,
			container.ID, nodev1.ImagePath(container.ID))
		if err != nil {
			log.Error("pulling image", "error", err)
			return nil, err
		}
		log.Info("done pulling image",
			"elapsed", pullStats.Duration.String(),
			"transferred_bytes", pullStats.TransferredBytes,
			"id", container.ID)
	}

	if err := os.Rename(nodev1.ImagePath(container.ID), nodev1.ImagePath(req.MigrationInfo.ImageId)); err != nil {
		log.Error("renaming image path", "error", err)
		return nil, err
	}
	if migration.Spec.LiveMigration {
		if !ns.liveMigrationSupported {
			_ = ns.setMigrationFailed(ctx, migration, req.PodInfo.ContainerName)
			log.Error(ErrLiveMigrationNotSupported.Error())
			return nil, ErrLiveMigrationNotSupported
		}

		log.Info("starting page server for migration", "name", migration.Name)

		if err := ns.newCriuLazyPages(ctx, criuLazyPages{
			Address:        container.PageServer.Host,
			Port:           int32(container.PageServer.Port),
			CheckpointPath: nodev1.SnapshotPath(req.MigrationInfo.ImageId),
			PeerPin:        sourcePin,
		}); err != nil {
			return nil, fmt.Errorf("unable to start lazy pages daemon: %w", err)
		}
	}

	return &nodev1.RestoreResponse{
		MigrationInfo: &nodev1.MigrationInfo{
			ImageId:       req.MigrationInfo.ImageId,
			LiveMigration: migration.Spec.LiveMigration,
			Ports:         container.Ports,
		},
	}, nil
}

func (ns *nodeService) setMigrationFailed(ctx context.Context, migration *v1.Migration, containerNames ...string) error {
	if err := ns.updateMigrationStatus(ctx, client.ObjectKeyFromObject(migration), func(m *v1.Migration) (bool, error) {
		for _, name := range containerNames {
			setOrUpdateContainerStatus(m, name, func(status *v1.MigrationContainerStatus) {
				status.Condition.Phase = v1.MigrationPhaseFailed
			})
		}
		return len(containerNames) > 0, nil
	}); err != nil {
		ns.log.Error("failed to update migration status", "container_names", containerNames)
		return err
	}
	return nil
}

func (ns *nodeService) FinishRestore(ctx context.Context, req *nodev1.RestoreRequest) (*nodev1.RestoreResponse, error) {
	log := ns.log.With("pod_name", req.PodInfo.Name,
		"namespace", req.PodInfo.Namespace,
		"container_name", req.PodInfo.ContainerName)
	log.Info("got finish restore request")

	migrationList := &v1.MigrationList{}
	if err := ns.kube.List(ctx, migrationList, client.InNamespace(req.PodInfo.Namespace)); err != nil {
		return nil, err
	}
	var migration *v1.Migration
	for _, mig := range migrationList.Items {
		if mig.Spec.TargetPod == req.PodInfo.Name {
			migration = &mig
			break
		}
	}
	if migration == nil {
		return nil, fmt.Errorf("unable to find matching migration for pod %s", req.PodInfo.Name)
	}

	var restoreDur time.Duration
	phase := v1.MigrationPhaseCompleted
	if len(migration.Spec.Containers) > 0 && migration.Spec.LiveMigration {
		defer func() {
			if err := os.RemoveAll(nodev1.ImagePath(req.MigrationInfo.ImageId)); err != nil {
				log.Error("cleaning up image path", "error", err)
			}
		}()
		restoreStats, err := getRestoreStats(req.MigrationInfo.ImageId)
		if err != nil {
			log.Error("unable to read criu restore stats", "error", err)
			phase = v1.MigrationPhaseFailed
		} else {
			if restoreStats.RestoreTime != nil {
				restoreDur = time.Microsecond * time.Duration(*restoreStats.RestoreTime)
			}
			log.Info("restore stats", "restore_dur", restoreDur, "pages_restored", restoreStats.PagesRestored)
		}
	}

	if err := ns.updateMigrationStatus(ctx, client.ObjectKeyFromObject(migration), func(m *v1.Migration) (bool, error) {
		setOrUpdateContainerStatus(m, req.PodInfo.ContainerName, func(status *v1.MigrationContainerStatus) {
			// in case the migration is already set to failed we skip updating it
			if status.Condition.Phase == v1.MigrationPhaseFailed {
				return
			}
			if restoreDur != 0 {
				status.RestoredAt = metav1.NewMicroTime(req.MigrationInfo.RestoreEnd.AsTime())
				// this is an approximation as we just use the time before calling
				// checkpoint and subtract it from when start of the container
				// returns. The process will be started a few milliseconds before
				// start returns. Using the Criu reported RestoreTime also seems
				// somewhat inaccurate as that results in lower freeze durations
				// than measeured by the actual process.
				status.MigrationDuration = metav1.Duration{Duration: status.RestoredAt.Sub(status.PausedAt.Time)}
			}
			status.Condition.Phase = phase
		})
		return true, nil
	}); err != nil {
		return nil, err
	}

	return &nodev1.RestoreResponse{}, nil
}

func getRestoreStats(imageID string) (*stats.RestoreStatsEntry, error) {
	imgDir, err := os.Open(nodev1.SnapshotPath(imageID))
	if err != nil {
		return nil, err
	}
	//nolint:errcheck
	defer imgDir.Close()

	return stats.CriuGetRestoreStats(imgDir)
}

func (ns *nodeService) findMatchingMigration(ctx context.Context, pod *corev1.Pod) (*v1.Migration, error) {
	notFoundErr := fmt.Errorf("no matching migration found")
	migration := &v1.Migration{}
	migrationList := &v1.MigrationList{}
	if err := retry.OnError(findMigrationBackoff,
		func(err error) bool { return errors.Is(err, notFoundErr) },
		func() error {
			if err := ns.kube.List(ctx, migrationList, client.InNamespace(pod.Namespace)); err != nil {
				return err
			}
			for _, mig := range migrationList.Items {
				if mig.ClaimedAndMatchesPod(pod) {
					migration = &mig
					return nil
				}

				if mig.MatchesPod(pod) && !mig.Claimed() {
					mig.Claim(pod.Name, ns.nodeName)
					if err := ns.kube.Update(ctx, &mig); err != nil {
						// if we get a conflict it means this migration has
						// already been claimed by another node. We continue to
						// try to find another one.
						if kerrors.IsConflict(err) {
							continue
						}
						return fmt.Errorf("claiming migration: %w", err)
					}
					migration = &mig
					return nil
				}
			}
			return notFoundErr
		}); err != nil {
		return nil, fmt.Errorf("timeout waiting for restore: %w", err)
	}
	return migration, nil
}

func (ns *nodeService) PrepareEvac(ctx context.Context, req *nodev1.EvacRequest) (*nodev1.EvacResponse, error) {
	log := ns.log.With("pod_name", req.PodInfo.Name,
		"namespace", req.PodInfo.Namespace,
		"container_name", req.PodInfo.ContainerName)
	log.Info("got evac preparation request")

	migration := &v1.Migration{
		ObjectMeta: metav1.ObjectMeta{
			Name:      req.PodInfo.Name,
			Namespace: req.PodInfo.Namespace,
		},
	}
	// wait for the migration to be claimed
	pCtx, cancel := context.WithTimeout(ctx, ns.timeouts.MigrationClaim)
	defer cancel()
	if err := pollUntilContextCancel(pCtx, func(ctx context.Context) (bool, error) {
		if err := ns.kube.Get(ctx, client.ObjectKeyFromObject(migration), migration); err != nil {
			if kerrors.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		if migration.Claimed() {
			log.Info("migration is claimed for evac")
			return true, nil
		}
		return migrationFailed(migration, req.PodInfo.ContainerName), nil
	}); err != nil {
		log.Error("prepare evac request failed", "name", migration.Name, "error", err)
		if err := ns.updateMigrationStatus(ctx, client.ObjectKeyFromObject(migration), func(m *v1.Migration) (bool, error) {
			setOrUpdateContainerStatus(m, req.PodInfo.ContainerName, func(status *v1.MigrationContainerStatus) {
				status.Condition.Phase = v1.MigrationPhaseUnclaimed
			})
			return true, nil
		}); err != nil {
			log.Error("failed to update migration status", "name", migration.Name, "error", err)
		}
		return nil, err
	}
	if migrationFailed(migration, req.PodInfo.ContainerName) {
		log.Info("migration is set to failed, aborting evac")
		return nil, errMigrationFailed
	}

	log.Info("waiting for migration restore to be ready")
	readyCtx, cancel := context.WithTimeout(ctx, ns.timeouts.MigrationReady)
	defer cancel()
	if err := pollUntilContextCancel(readyCtx, func(ctx context.Context) (bool, error) {
		if err := ns.kube.Get(ctx, client.ObjectKeyFromObject(migration), migration); err != nil {
			return false, err
		}
		return migration.Spec.RestoreReady || migrationFailed(migration, req.PodInfo.ContainerName), nil
	}); err != nil {
		return nil, err
	}
	if migrationFailed(migration, req.PodInfo.ContainerName) {
		log.Info("migration is set to failed, aborting evac")
		return nil, errMigrationFailed
	}
	log.Info("evac prepare done")

	return &nodev1.EvacResponse{}, nil
}

func (ns *nodeService) Evac(ctx context.Context, req *nodev1.EvacRequest) (*nodev1.EvacResponse, error) {
	log := ns.log.With("pod_name", req.PodInfo.Name,
		"namespace", req.PodInfo.Namespace,
		"container_name", req.PodInfo.ContainerName)
	log.Info("got evac request",
		"image_id", req.MigrationInfo.ImageId)

	pod := &corev1.Pod{}
	nsName := types.NamespacedName{
		Name:      req.PodInfo.Name,
		Namespace: req.PodInfo.Namespace,
	}
	if err := ns.kube.Get(ctx, nsName, pod); err != nil {
		return nil, err
	}

	var pageServer *v1.MigrationServer
	if req.MigrationInfo.LiveMigration {
		if !ns.liveMigrationSupported {
			log.Error(ErrLiveMigrationNotSupported.Error())
			return nil, ErrLiveMigrationNotSupported
		}
		tlsConfig := ns.tlsConfig
		if !ns.pageServerTLS {
			tlsConfig = nil
		}
		psp := newPageServerProxy("0.0.0.0:0", nodev1.LazyPagesSocket(req.MigrationInfo.ImageId), tlsConfig, nil, log)
		psp.authorize = func(ctx context.Context, peerPin string) error {
			return ns.authorizeMigrationPeer(ctx, peerPin, req.MigrationInfo.ImageId)
		}
		pspContext, cancel := context.WithTimeout(context.Background(), ns.timeouts.PagesTransfer)
		if err := psp.Start(pspContext); err != nil {
			log.Error("page server src proxy", "error", err)
		}
		pageServer = &v1.MigrationServer{
			Host: ns.host, Port: psp.Port(),
		}
		log.Info("started page server src proxy", "port", psp.Port(), "tls", ns.pageServerTLS)
		go func() {
			if err := psp.Wait(); err != nil {
				log.Error("page server src proxy", "error", err)
			}
			cancel()
			log.Info("page server src proxy closed")
		}()
	}

	if err := ns.updateMigration(ctx, nsName, func(migration *v1.Migration) (bool, error) {
		if found := updateContainerSpec(migration, req.PodInfo.ContainerName, func(mc *v1.MigrationContainer) {
			mc.ImageServer = &v1.MigrationServer{
				Host: ns.host,
				Port: ns.imageServicePort,
			}
			mc.PageServer = pageServer
			mc.Ports = req.PodInfo.Ports
			log.Debug("found our container, setting migration servers")
		}); !found {
			return false, fmt.Errorf("migration does not have image for requested container %s", req.PodInfo.ContainerName)
		}
		migration.Spec.LiveMigration = req.MigrationInfo.LiveMigration
		return true, nil
	}); err != nil {
		return nil, err
	}
	if pageServer != nil {
		log.Info("set page server in evac", "host", ns.host, "port", pageServer.Port)
	}

	if err := ns.updateMigrationStatus(ctx, nsName, func(migration *v1.Migration) (bool, error) {
		if getContainerStatus(migration, req.PodInfo.ContainerName).Condition.Phase == v1.MigrationPhaseCompleted {
			return false, nil
		}
		setOrUpdateContainerStatus(migration, req.PodInfo.ContainerName, func(status *v1.MigrationContainerStatus) {
			status.PausedAt = metav1.NewMicroTime(req.MigrationInfo.PausedAt.AsTime())
			status.Condition.Phase = v1.MigrationPhaseRunning
		})
		return true, nil
	}); err != nil {
		return nil, err
	}

	return &nodev1.EvacResponse{}, nil
}

// AbortEvac aborts a migration of a specific container by setting it as failed.
func (ns *nodeService) AbortEvac(ctx context.Context, req *nodev1.EvacRequest) (*nodev1.EvacResponse, error) {
	migration := &v1.Migration{
		ObjectMeta: metav1.ObjectMeta{
			Name:      req.PodInfo.Name,
			Namespace: req.PodInfo.Namespace,
		},
	}
	log := ns.log.With("pod_name", req.PodInfo.Name,
		"namespace", req.PodInfo.Namespace,
		"container_name", req.PodInfo.ContainerName)
	log.Info("got evac abort, updating migration to failed")
	if err := ns.kube.Get(ctx, client.ObjectKeyFromObject(migration), migration); err != nil {
		return &nodev1.EvacResponse{}, err
	}
	return &nodev1.EvacResponse{}, ns.setMigrationFailed(ctx, migration, req.PodInfo.ContainerName)
}

func (ns *nodeService) local(host string) bool {
	return ns.host == host
}

type updateFunc func(*v1.Migration) (updateNeeded bool, err error)

func (ns *nodeService) updateMigration(ctx context.Context, nsName types.NamespacedName, update updateFunc) error {
	migration := &v1.Migration{}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := ns.kube.Get(ctx, nsName, migration); err != nil {
			return err
		}
		updateNeeded, err := update(migration)
		if err != nil {
			return err
		}
		if !updateNeeded {
			return nil
		}
		return ns.kube.Update(ctx, migration)
	})
}

func (ns *nodeService) updateMigrationStatus(ctx context.Context, nsName types.NamespacedName, update updateFunc) error {
	migration := &v1.Migration{}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := ns.kube.Get(ctx, nsName, migration); err != nil {
			return err
		}
		updateNeeded, err := update(migration)
		if err != nil {
			return err
		}
		if !updateNeeded {
			return nil
		}
		if err := ns.kube.Status().Update(ctx, migration); err != nil {
			return err
		}
		return nil
	})
}

func updateContainerSpec(migration *v1.Migration, containerName string, updateFunc func(*v1.MigrationContainer)) (found bool) {
	for i, container := range migration.Spec.Containers {
		if container.Name == containerName {
			updateFunc(&migration.Spec.Containers[i])
			return true
		}
	}
	return false
}

func getContainerStatus(migration *v1.Migration, containerName string) v1.MigrationContainerStatus {
	for i, container := range migration.Status.Containers {
		if container.Name == containerName {
			return migration.Status.Containers[i]
		}
	}
	return v1.MigrationContainerStatus{}
}

func setOrUpdateContainerStatus(migration *v1.Migration, containerName string, updateFunc func(*v1.MigrationContainerStatus)) {
	for i, container := range migration.Status.Containers {
		if container.Name == containerName {
			updateFunc(&migration.Status.Containers[i])
			return
		}
	}
	status := v1.MigrationContainerStatus{Name: containerName}
	updateFunc(&status)
	migration.Status.Containers = append(migration.Status.Containers, status)
}

// pollUntilContextCancel wraps wait.PollUntilContextCancel with some defaults.
// It has a low interval of 10 milliseconds to be able to have very little delay
// on certain events and calls the condition immediately.
func pollUntilContextCancel(ctx context.Context, condition wait.ConditionWithContextFunc) error {
	return wait.PollUntilContextCancel(ctx, time.Millisecond*10, true, condition)
}

func migrationFinal(migration *v1.Migration, containerName string) bool {
	return slices.ContainsFunc(
		migration.Status.Containers,
		func(container v1.MigrationContainerStatus) bool {
			return container.Name == containerName &&
				container.Condition.Phase.Final()
		},
	)
}

func migrationFailed(migration *v1.Migration, containerName string) bool {
	return slices.ContainsFunc(
		migration.Status.Containers,
		func(container v1.MigrationContainerStatus) bool {
			return container.Name == containerName &&
				container.Condition.Phase == v1.MigrationPhaseFailed
		},
	)
}
