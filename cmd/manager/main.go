package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"path/filepath"
	goruntime "runtime"
	"runtime/debug"
	"syscall"
	"time"

	"github.com/laravel/zeropod/activator"
	nodev1 "github.com/laravel/zeropod/api/node/v1"
	v1 "github.com/laravel/zeropod/api/runtime/v1"
	shimv1 "github.com/laravel/zeropod/api/shim/v1"
	"github.com/laravel/zeropod/manager"
	"github.com/laravel/zeropod/manager/capacity"
	"github.com/laravel/zeropod/manager/node"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/config"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	ctrlmanager "sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

var (
	metricsAddr    = flag.String("metrics-addr", ":8080", "address of the metrics server")
	nodeServerAddr = flag.String("node-server-addr", ":8090", "address of the node server")
	debugFlag      = flag.Bool("debug", false, "enable debug logs")
	inPlaceScaling = flag.Bool("in-place-scaling", false,
		"enable in-place resource scaling, requires InPlacePodVerticalScaling feature flag")
	statusLabels           = flag.Bool("status-labels", false, "update pod labels to reflect container status")
	trackerIgnoreLocalhost = flag.Bool("tracker-ignore-localhost", true, "set to ignore traffic from localhost in socket tracker (Deprecated: this has moved to the installer)")
	//lint:ignore U1000 kept for compatibility
	probeBinaryName         = flag.String("probe-binary-name", "kubelet", "set the probe binary name for probe detection (Deprecated: this has moved to the installer)")
	statusEvents            = flag.Bool("status-events", false, "create status events to reflect container status")
	versionFlag             = flag.Bool("version", false, "output version and exit")
	maxConcurrentReconciles = flag.Int("max-concurrent-reconciles", 10, "num reconciles the pod controller processes concurrently")
	pagesTransferTimeout    = flag.Duration("pages-transfer-timeout", node.DefaultTimeouts.PagesTransfer, "how long to wait for pages transfer")
	migrationServersTimeout = flag.Duration("migration-servers-timeout", node.DefaultTimeouts.MigrationServers, "how long to wait for migration servers")
	migrationClaimTimeout   = flag.Duration("migration-claim-timeout", node.DefaultTimeouts.MigrationClaim, "how long to wait for migration to be claimed")
	migrationReadyTimeout   = flag.Duration("migration-ready-timeout", node.DefaultTimeouts.MigrationReady, "how long to wait for migration to be ready")
	autoGCMigrations        = flag.Bool("auto-gc-migrations", true, "automatically garbage collect migrations when owning pod is deleted")

	capacityEvictionTimeout      = flag.Duration("capacity-eviction-timeout", node.DefaultTimeouts.EvictionTimeout, "how long to wait for capacity eviction")
	capacityEvictionThreshold    = flag.Float64("capacity-eviction-threshold", 1.0, "the threshold when capacity eviction starts. Can be above 1.0 for overprovisioning.")
	capacityEvictionThresholdCPU = flag.Float64("capacity-eviction-threshold-cpu", 1.0, "the threshold for cpu when capacity eviction starts. Overrides generic threshold.")
	capacityEvictionThresholdMem = flag.Float64("capacity-eviction-threshold-memory", 1.0, "the threshold for memory when capacity eviction starts. Overrides generic threshold.")
	capacitySystemMemory         = flag.Bool("capacity-system-memory", false, "use system memory instead of pod requests for capacity tracking")
	capacityReservationTTL       = flag.Duration("capacity-restore-reservation-ttl", 3*time.Second, "how long the memory of an admitted restore is added to the system memory usage before it is expected to show up in it.")
	denyDeletionRestore          = flag.Bool("deny-deletion-restore", false, "deny restoring containers of pods that are being deleted")

	version   = ""
	revision  = ""
	goVersion = goruntime.Version()
)

func init() {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return
	}

	if version == "" {
		version = info.Main.Version
	}

	for _, kv := range info.Settings {
		switch kv.Key {
		case "vcs.revision":
			revision = kv.Value
		}
	}
}

func main() {
	flag.Parse()

	if *versionFlag {
		printVersion()
		os.Exit(0)
	}

	opts := &slog.HandlerOptions{Level: slog.LevelInfo}
	if *debugFlag {
		opts.Level = slog.LevelDebug
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, opts))
	log.Info("starting manager",
		"metrics-addr", *metricsAddr,
		"node-server-addr", *nodeServerAddr,
		"version", version,
		"revision", revision,
		"go", goVersion,
	)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	activatorOpts := []activator.BPFOpts{
		activator.TrackerIgnoreLocalhost(*trackerIgnoreLocalhost),
	}
	redirector, err := manager.AttachRedirectors(ctx, log, activatorOpts...)
	if err != nil {
		log.Warn("attaching redirectors failed: restoring containers on traffic is disabled", "err", err)
	}

	nodeName, ok := os.LookupEnv(nodev1.NodeNameEnvKey)
	if !ok {
		log.Error("could not find node name, env is not set", "env", nodev1.NodeNameEnvKey)
	}
	mgr, err := newControllerManager(nodeName)
	if err != nil {
		log.Error("creating controller manager", "err", err)
		os.Exit(1)
	}

	podHandlers := []manager.PodHandler{}
	var labeller, scaler manager.PodHandler
	if *statusLabels {
		labeller = manager.NewPodLabeller(log)
		podHandlers = append(podHandlers, labeller)
	}
	if *inPlaceScaling {
		scaler = manager.NewPodScaler(log)
		podHandlers = append(podHandlers, scaler)
	}
	if *statusEvents {
		podHandlers = append(podHandlers, manager.NewEventCreator(log))
	}

	col := manager.NewCollector(log)
	sc := manager.SubscriberConfig{Log: log, Kube: mgr.GetClient(), Collector: col}
	if err := manager.StartSubscribers(ctx, sc, podHandlers...); err != nil {
		log.Error("starting subscribers", "err", err)
		os.Exit(1)
	}

	registry := prometheus.NewRegistry()
	if err := registry.Register(col); err != nil {
		slog.Error("registering metrics", "err", err)
		os.Exit(1)
	}

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(
		registry,
		promhttp.HandlerOpts{
			EnableOpenMetrics: true,
		}),
	)
	mux.Handle("/probe", http.HandlerFunc(probeHander(redirector, log)))
	server := &http.Server{Addr: *metricsAddr, Handler: mux}

	go func() {
		if err := server.ListenAndServe(); err != nil {
			if !errors.Is(err, http.ErrServerClosed) {
				log.Error("serving metrics", "err", err)
				os.Exit(1)
			}
		}
	}()

	var cap capacity.Tracker
	cpuThreshold, memoryThreshold := *capacityEvictionThreshold, *capacityEvictionThreshold
	if *capacityEvictionThresholdCPU != *capacityEvictionThreshold {
		cpuThreshold = *capacityEvictionThresholdCPU
	}
	if *capacityEvictionThresholdMem != *capacityEvictionThreshold {
		memoryThreshold = *capacityEvictionThresholdMem
	}
	trackerOpts := []capacity.TrackerOption{
		capacity.CPUThreshold(cpuThreshold),
		capacity.MemoryThreshold(memoryThreshold),
		capacity.ReservationTTL(*capacityReservationTTL),
	}
	if *capacitySystemMemory {
		cap = capacity.NewSystemMemoryTracker(registry, nodeName, trackerOpts...)
	} else {
		cap = capacity.NewNodeTracker(registry, nodeName, trackerOpts...)
	}

	if err := manager.NewPodController(
		ctx, mgr, log,
		manager.AutoGCMigrations(*autoGCMigrations),
		manager.RegisterPodLabeller(labeller),
		manager.RegisterPodScaler(scaler),
		manager.CapacityTracker(cap),
	); err != nil {
		log.Error("running pod controller", "error", err)
	}
	if err := manager.NewMigrationController(ctx, mgr, log); err != nil {
		log.Error("running migration controller", "error", err)
	}

	go func() {
		if err := mgr.Start(ctx); err != nil {
			log.Error("starting controller manager", "error", err)
			os.Exit(1)
		}
	}()

	// the node server publishes the node key through the cached client, so
	// the cache has to be running first.
	if !mgr.GetCache().WaitForCacheSync(ctx) {
		log.Error("waiting for cache sync")
		os.Exit(1)
	}

	nodeServer, err := node.NewServer(
		*nodeServerAddr,
		mgr.GetClient(),
		log,
		node.ServerTimeouts(node.Timeouts{
			PagesTransfer:    *pagesTransferTimeout,
			MigrationServers: *migrationServersTimeout,
			MigrationClaim:   *migrationClaimTimeout,
			MigrationReady:   *migrationReadyTimeout,
			EvictionTimeout:  *capacityEvictionTimeout,
		}),
		node.CapacityTracker(cap),
		node.DenyDeletionRestore(*denyDeletionRestore),
	)
	if err != nil {
		log.Error("creating node server", "err", err)
		os.Exit(1)
	}
	go nodeServer.Start(ctx)

	<-ctx.Done()
	log.Info("stopping manager")
	if err := server.Shutdown(ctx); err != nil {
		log.Error("shutting down server", "err", err)
	}
}

func newControllerManager(nodeName string) (ctrlmanager.Manager, error) {
	cfg, err := config.GetConfig()
	if err != nil {
		return nil, fmt.Errorf("getting client config: %w", err)
	}
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	if err := v1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	mgr, err := ctrlmanager.New(cfg, ctrlmanager.Options{
		Scheme: scheme, Metrics: server.Options{BindAddress: "0"},
		Controller: ctrlconfig.Controller{MaxConcurrentReconciles: *maxConcurrentReconciles},
		Cache: cache.Options{
			ByObject: map[client.Object]cache.ByObject{
				// for pods we're only interested in objects that are running on
				// the same node as the manager. This will reduce memory usage
				// as we only keep a subset of all pods in the cache.
				&corev1.Pod{}: cache.ByObject{
					Field: fields.SelectorFromSet(fields.Set{
						"spec.nodeName": nodeName,
					}),
				},
				// all zeropod nodes are cached as we need the published keys
				// of the other nodes during migrations. The images in the
				// status are by far the largest part of a node, so we drop
				// them along with the managed fields.
				&corev1.Node{}: cache.ByObject{
					Label: labels.SelectorFromSet(labels.Set{
						shimv1.NodeLabel: "true",
					}),
					Transform: func(obj any) (any, error) {
						if node, ok := obj.(*corev1.Node); ok {
							node.ManagedFields = nil
							node.Status.Images = nil
						}
						return obj, nil
					},
				},
			},
		},
	})
	if err != nil {
		return nil, err
	}
	return mgr, nil
}

// probeHandler responds to kublet probes and extracts the remoteAddr to
// populate the kubeletAddr of the redirector which is used for probe detection.
func probeHander(redirector *manager.Redirector, log *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		host, _, err := net.SplitHostPort(r.RemoteAddr)
		if err == nil {
			addr, err := netip.ParseAddr(host)
			if err == nil {
				if redirector != nil {
					if err := redirector.InitKubeletAddr(addr); err != nil {
						log.Error("init kubelet addr failed", "error", err)
					}
				}
			}
		}
		_ = r.Body.Close()
		w.WriteHeader(http.StatusOK)
		if _, err := fmt.Fprint(w, http.StatusText(http.StatusOK)); err != nil {
			log.Error("writing probe response", "error", err)
		}
	}
}

func printVersion() {
	fmt.Printf("%s:\n", filepath.Base(os.Args[0]))
	fmt.Println("  Version: ", version)
	fmt.Println("  Revision:", revision)
	fmt.Println("  Go version:", goVersion)
	fmt.Println("")
}
