package task

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/containerd/cgroups/v3"
	"github.com/containerd/cgroups/v3/cgroup1"
	cgroupsv2 "github.com/containerd/cgroups/v3/cgroup2"
	cgroupv2stats "github.com/containerd/cgroups/v3/cgroup2/stats"
	eventstypes "github.com/containerd/containerd/api/events"
	taskAPI "github.com/containerd/containerd/api/runtime/task/v3"
	"github.com/containerd/containerd/api/types/task"
	"github.com/containerd/containerd/v2/cmd/containerd-shim-runc-v2/process"
	"github.com/containerd/containerd/v2/cmd/containerd-shim-runc-v2/runc"
	"github.com/containerd/containerd/v2/core/events"
	"github.com/containerd/containerd/v2/pkg/oom"
	oomv1 "github.com/containerd/containerd/v2/pkg/oom/v1"
	"github.com/containerd/containerd/v2/pkg/shim"
	"github.com/containerd/containerd/v2/pkg/shutdown"
	"github.com/containerd/containerd/v2/pkg/sys/reaper"
	runcC "github.com/containerd/go-runc"
	"github.com/containerd/log"
	"github.com/containerd/ttrpc"
	"github.com/moby/sys/userns"

	"github.com/containerd/typeurl/v2"
	"github.com/laravel/zeropod/activator"
	v1 "github.com/laravel/zeropod/api/shim/v1"
	zshim "github.com/laravel/zeropod/shim"
	oomv2 "github.com/laravel/zeropod/shim/task/oom"
	"google.golang.org/protobuf/types/known/emptypb"
)

// containerTypeSandbox represents a pod sandbox container
// from github.com/containerd/containerd/v2/internal/cri/annotations
const containerTypeSandbox = "sandbox"

var (
	_ = (shim.TTRPCService)(&wrapper{})
)

func NewZeropodService(ctx context.Context, publisher shim.Publisher, sd shutdown.Service) (taskAPI.TTRPCTaskService, error) {
	var (
		ep  oom.Watcher
		err error
	)
	if cgroups.Mode() != cgroups.Unified {
		ep, err = oomv1.New(publisher)
		if err != nil {
			return nil, err
		}
		go ep.Run(ctx)
	}
	s := &service{
		context:              ctx,
		events:               make(chan any, 128),
		ec:                   make(chan runcC.Exit, 32),
		cg1oom:               ep,
		cg2oom:               oomv2.New(),
		publisher:            publisher,
		shutdown:             sd,
		containers:           make(map[string]*runc.Container),
		running:              make(map[int][]containerProcess),
		runningExecs:         make(map[*runc.Container]int),
		execCountSubscribers: make(map[*runc.Container]chan<- int),
		containerInitExit:    make(map[*runc.Container]runcC.Exit),
		exitSubscribers:      make(map[*map[int][]runcC.Exit]struct{}),
	}
	w := &wrapper{
		service:           s,
		zeropodContainers: make(map[string]*zshim.Container),
		zeropodEvents:     make(chan *v1.ContainerStatus, 128),
		exitChan:          reaper.Default.Subscribe(),
		shimLog:           newShimLog(),
	}
	go w.processExits()

	runcC.Monitor = reaper.Default
	if err := w.initPlatform(); err != nil {
		return nil, fmt.Errorf("failed to initialized platform behavior: %w", err)
	}
	go w.forward(ctx, exitPublisher{Publisher: publisher, w: w})
	sd.RegisterCallback(func(ctx context.Context) error {
		w.mut.Lock()
		defer w.mut.Unlock()
		for _, c := range w.zeropodContainers {
			c.Stop(ctx)
		}
		return nil
	})

	if address, err := shim.ReadAddress("address"); err == nil {
		sd.RegisterCallback(func(context.Context) error {
			if err := shim.RemoveSocket(shimSocketAddress(address)); err != nil {
				log.G(ctx).Errorf("removing zeropod socket: %s", err)
			}
			return shim.RemoveSocket(address)
		})
	}

	if id, err := shimID(); err == nil {
		go startShimServer(ctx, id, w)
	} else {
		log.G(ctx).Errorf("unable to get shim ID: %s", err)
	}

	return w, nil
}

type wrapper struct {
	*service

	mut               sync.Mutex
	zeropodContainers map[string]*zshim.Container
	zeropodEvents     chan *v1.ContainerStatus
	exitChan          chan runcC.Exit
	shimLog           *shimLog
}

func (w *wrapper) RegisterTTRPC(server *ttrpc.Server) error {
	// TODO: switch to taskServiceV3 once containerd 2 is widely adopted.
	registerTaskService(taskServiceV2, server, w)
	return nil
}

func (w *wrapper) Create(ctx context.Context, r *taskAPI.CreateTaskRequest) (_ *taskAPI.CreateTaskResponse, err error) {
	spec, err := zshim.GetSpec(r.Bundle)
	if err != nil {
		return nil, err
	}

	cfg, err := v1.NewConfig(ctx, spec)
	if err != nil {
		return nil, err
	}

	// if we have a sandbox container or the container does not match the
	// configured one(s) we should not do anything further with the container.
	if cfg.ContainerType == containerTypeSandbox ||
		!cfg.IsZeropodContainer() {
		log.G(ctx).Debugf("ignoring container: %q of type %q", cfg.ContainerName, cfg.ContainerType)
		return w.service.Create(ctx, r)
	}

	zeropodContainer, err := zshim.New(w.context, cfg, r, w.platform, w.zeropodEvents)
	if err != nil {
		return nil, fmt.Errorf("error creating scaled container: %w", err)
	}

	w.setZeropodContainer(r.ID, zeropodContainer)
	zeropodContainer.RegisterPreRestore(w.preRestore)

	zeropodContainer.RegisterPostRestore(func(c *runc.Container, handleStarted zshim.HandleStartedFunc) {
		w.postRestore(c, handleStarted)
	})

	if cfg.AnyMigrationEnabled() {
		skipStart, err := zshim.MigrationRestore(ctx, r, cfg)
		if err != nil {
			if errors.Is(err, zshim.ErrRestoreRequestFailed) ||
				errors.Is(err, zshim.ErrRestoreDial) ||
				errors.Is(err, zshim.ErrInvalidCheckpoint) {
				// if the restore fails with ErrRestoreRequestFailed it's very
				// likely it simply did not find a matching migration. Equally,
				// if the shim can't manage to dial the node service there's no
				// chance it can be restored. We log it and create the container
				// from scratch.
				log.G(ctx).WithError(err).Error("restore request failed")
			} else {
				return nil, err
			}
		}
		zeropodContainer.SetSkipStart(skipStart)

		if !cfg.DisableMigrateData {
			if err := zshim.MoveImageToUpperDir(r.Checkpoint, r.Rootfs); err != nil {
				log.G(ctx).WithError(err).Error("restoring container data failed, creating container from scratch")
				r.Checkpoint = ""
				zeropodContainer.SetSkipStart(false)
			}
		}
	}

	return w.service.Create(ctx, r)
}

func (w *wrapper) Start(ctx context.Context, r *taskAPI.StartRequest) (*taskAPI.StartResponse, error) {
	log.G(ctx).Infof("start called in zeropod service %s, %s", r.ID, r.ExecID)

	zeropodContainer, ok := w.getZeropodContainer(r.ID)
	if !ok || r.ExecID != "" {
		return w.service.Start(ctx, r)
	}

	container, err := w.getContainer(r.ID)
	if err != nil {
		return nil, err
	}

	beforeStart := time.Now()
	var resp *taskAPI.StartResponse
	if !zeropodContainer.SkipStart() {
		log.G(ctx).Infof("starting zeropod container: %s", zeropodContainer.Config().ContainerName)
		resp, err = w.service.Start(ctx, r)
		if err != nil {
			return nil, err
		}
	} else {
		log.G(ctx).Infof("skipping start of migrated zeropod container: %s", zeropodContainer.Config().ContainerName)
		resp = &taskAPI.StartResponse{
			Pid: 0,
		}
	}

	if err := zeropodContainer.Register(ctx, container); err != nil {
		return nil, fmt.Errorf("registering container: %w", err)
	}

	if zeropodContainer.Config().AnyMigrationEnabled() {
		if err := zshim.FinishRestore(ctx, r.ID, zeropodContainer.Config(), beforeStart); err != nil {
			log.G(ctx).Errorf("error finishing restore: %s", err)
		}
	}
	if zeropodContainer.SkipStart() {
		return resp, nil
	}

	zeropodContainer.ScheduleScaleDown()
	return resp, err
}

func (w *wrapper) setZeropodContainer(id string, container *zshim.Container) {
	w.mut.Lock()
	w.zeropodContainers[id] = container
	w.mut.Unlock()
}

func (w *wrapper) deleteZeropodContainer(id string) {
	w.mut.Lock()
	delete(w.zeropodContainers, id)
	w.mut.Unlock()
}

func (w *wrapper) getZeropodContainer(id string) (*zshim.Container, bool) {
	w.mut.Lock()
	container, ok := w.zeropodContainers[id]
	w.mut.Unlock()
	return container, ok
}

func (w *wrapper) Exec(ctx context.Context, r *taskAPI.ExecProcessRequest) (*emptypb.Empty, error) {
	zeropodContainer, ok := w.getZeropodContainer(r.ID)
	if !ok {
		return w.service.Exec(ctx, r)
	}

	scaledDown := zeropodContainer.AddExec(r.ExecID)
	zeropodContainer.CancelScaleDown()

	if scaledDown {
		log.G(ctx).Printf("got exec for scaled down container, restoring")

		if _, _, err := zeropodContainer.Restore(ctx); err != nil && !errors.Is(err, zshim.ErrAlreadyRestored) {
			if errors.Is(err, zshim.ErrNoCapacity) {
				log.G(ctx).Info("no capacity to restore for exec")
				w.execDone(zeropodContainer, r.ExecID)
				return &emptypb.Empty{}, fmt.Errorf("no capacity to restore for exec")
			}

			// restore failed, this is currently unrecoverable, so we set the
			// process to exited and let the runtime recreate it.
			zeropodContainer.Process().SetExited(1)
			zeropodContainer.InitialProcess().SetExited(1)
			log.G(ctx).Errorf("error restoring container, exiting process: %s", err)
		}
	}

	// no-op unless dry-run is active and currently simulating scaled down
	zeropodContainer.DryRunExec(ctx)

	resp, err := w.service.Exec(ctx, r)
	if err != nil {
		w.execDone(zeropodContainer, r.ExecID)
	}
	return resp, err
}

// execDone stops tracking an exec and schedules a scale down if it was the
// last one in flight.
func (w *wrapper) execDone(c *zshim.Container, execID string) {
	if c.RemoveExec(execID) > 0 {
		return
	}
	c.ScheduleScaleDown()
}

func (w *wrapper) Pids(ctx context.Context, r *taskAPI.PidsRequest) (*taskAPI.PidsResponse, error) {
	zeropodContainer, ok := w.getZeropodContainer(r.ID)
	if ok && zeropodContainer.ScaledDown() {
		log.G(ctx).Debugf("pids of scaled down container, returning last known pid: %v", zeropodContainer.Pid())
		return &taskAPI.PidsResponse{
			Processes: []*task.ProcessInfo{{Pid: uint32(zeropodContainer.Pid())}},
		}, nil
	}

	return w.service.Pids(ctx, r)
}

func (w *wrapper) Delete(ctx context.Context, r *taskAPI.DeleteRequest) (*taskAPI.DeleteResponse, error) {
	log.G(ctx).Info("delete called")
	if r.ExecID == "" {
		w.moveShimLog(ctx, r.ID)
	}
	zeropodContainer, ok := w.getZeropodContainer(r.ID)
	if !ok {
		if err := w.cleanSandboxPin(ctx, r); err != nil {
			log.G(ctx).WithError(err).Error("cleaning up sandbox pin")
		}
		return w.service.Delete(ctx, r)
	}
	log.G(ctx).Infof("delete called in zeropod: %s", zeropodContainer.ID())

	if r.ExecID == "" {
		zeropodContainer.Stop(ctx)
		w.deleteZeropodContainer(r.ID)
	} else {
		w.execDone(zeropodContainer, r.ExecID)
	}
	return w.service.Delete(ctx, r)
}

// moveShimLog has to be called before the delete call returns as containerd
// closes the log fifo of the bundle afterwards.
func (w *wrapper) moveShimLog(ctx context.Context, id string) {
	if w.shimLog == nil {
		return
	}
	w.mu.Lock()
	container, ok := w.containers[id]
	var candidates []string
	for _, c := range w.containers {
		if c.ID != id {
			candidates = append(candidates, c.Bundle)
		}
	}
	w.mu.Unlock()
	if !ok {
		return
	}
	if err := w.shimLog.moveFrom(container.Bundle, candidates); err != nil {
		log.G(ctx).WithError(err).Warn("moving shim log to remaining task")
	}
}

// Update a running container
func (w *wrapper) Update(ctx context.Context, r *taskAPI.UpdateTaskRequest) (*emptypb.Empty, error) {
	zeropodContainer, ok := w.getZeropodContainer(r.ID)
	if !ok || !zeropodContainer.ScaledDown() {
		return w.service.Update(ctx, r)
	}

	log.G(ctx).Infof("ignoring update for scaled down zeropod: %s", zeropodContainer.ID())
	return &emptypb.Empty{}, nil
}

func (w *wrapper) Stats(ctx context.Context, r *taskAPI.StatsRequest) (*taskAPI.StatsResponse, error) {
	zeropodContainer, ok := w.getZeropodContainer(r.ID)
	if ok && zeropodContainer.ScaledDown() {
		return scaledDownStats()
	}
	return w.service.Stats(ctx, r)
}

func scaledDownStats() (*taskAPI.StatsResponse, error) {
	// if everything is zero, the metrics server discards the metrics so we set
	// 1 for cpu/memory usage.
	metrics := &cgroupv2stats.Metrics{
		CPU: &cgroupv2stats.CPUStat{
			UsageUsec: 1,
		},
		Memory: &cgroupv2stats.MemoryStat{
			Usage: 1,
		},
	}

	data, err := typeurl.MarshalAny(metrics)
	if err != nil {
		return nil, err
	}
	return &taskAPI.StatsResponse{
		Stats: typeurl.MarshalProto(data),
	}, nil
}

func (w *wrapper) Kill(ctx context.Context, r *taskAPI.KillRequest) (*emptypb.Empty, error) {
	zeropodContainer, ok := w.getZeropodContainer(r.ID)
	if !ok {
		return w.service.Kill(ctx, r)
	}
	zeropodContainer.CheckpointRestore.Lock()
	//lint:ignore SA2001 ensure cr is finished
	//nolint:staticcheck
	zeropodContainer.CheckpointRestore.Unlock()

	log.G(ctx).Infof("kill called in zeropod: %s", zeropodContainer.ID())
	zeropodContainer.CancelScaleDown()

	if len(r.ExecID) == 0 {
		if zeropodContainer.MigrationEnabled() {
			log.G(ctx).Info("migrating instead of killing process")
			if err := zeropodContainer.Evac(ctx, zeropodContainer.ScaledDown()); err != nil {
				log.G(ctx).WithError(err).Error("evac failed, exiting normally")
			} else if zeropodContainer.EvacDrainStarted() {
				// after a successful evac we start the connection draining
				// asynchronously. Return here to signal that we received the
				// kill.
				return &emptypb.Empty{}, nil
			}
		}

		if zeropodContainer.ScaledDown() {
			log.G(ctx).Infof("requested scaled down process %d to be killed", zeropodContainer.Process().Pid())
			zeropodContainer.Process().SetExited(0)
			zeropodContainer.InitialProcess().SetExited(0)
			zeropodContainer.ReleaseLogFIFOs()
			return w.service.Kill(ctx, r)
		}

		log.G(ctx).Infof("requested container %s to be killed", r.ID)
		zeropodContainer.CancelScaleDown()
	}

	return w.service.Kill(ctx, r)
}

func (w *wrapper) processExits() {
	go w.service.processExits()
	for e := range w.exitChan {
		w.lifecycleMu.Lock()
		cps := w.running[e.Pid]
		w.lifecycleMu.Unlock()
		// handleExit may block while C/R is running so don't let this block
		// other containers from exiting.
		go w.handleExit(e, cps)
	}
}

func (w *wrapper) handleExit(e runcC.Exit, cps []containerProcess) {
	preventExit := false
	for _, cp := range cps {
		if w.preventExit(cp) {
			preventExit = true
		}
	}
	if preventExit {
		// cleanup running and exec maps
		w.lifecycleMu.Lock()
		delete(w.running, e.Pid)
		for _, cp := range cps {
			delete(w.execCountSubscribers, cp.Container)
			delete(w.runningExecs, cp.Container)
		}
		w.lifecycleMu.Unlock()
		return
	}
	// pass event to service exit channel
	w.ec <- e
}

func (w *wrapper) preventExit(cp containerProcess) bool {
	zeropodContainer, ok := w.getZeropodContainer(cp.Container.ID)
	if ok {
		zeropodContainer.CheckpointRestore.Lock()
		defer zeropodContainer.CheckpointRestore.Unlock()
		if zeropodContainer.ScaledDown() {
			ctx := zshim.WithContainerLogger(w.context, cp.Container.ID)
			log.G(ctx).Infof("not setting exited because process has scaled down: %v", cp.Process.Pid())
			return true
		}

		// A process can exit before Register initializes these references,
		// including when Start fails. Let the task service handle that exit.
		initial := zeropodContainer.InitialProcess()
		current := zeropodContainer.Process()

		if initial != nil && current != nil && cp.Process.ID() == initial.ID() &&
			cp.Process.Pid() != current.Pid() {
			ctx := zshim.WithContainerLogger(w.context, cp.Container.ID)
			log.G(ctx).Infof("not setting exited because process %v has been replaced by %v", cp.Process.Pid(), current.Pid())
			return true
		}
	}

	return false
}

// preRestore should be called before restoring as it calls preStart in the
// task service to get the handleStarted closure. The returned cleanup has to
// be called after handleStarted.
func (w *wrapper) preRestore() (zshim.HandleStartedFunc, func()) {
	w.lifecycleMu.Lock()
	defer w.lifecycleMu.Unlock()
	return w.preStart(nil)
}

// postRestore replaces the container in the task service. This is important
// to call after restore since the container object will have changed.
// Additionally, this also calls the passed in handleStarted to make sure we
// monitor the process exits of the newly restored process.
func (w *wrapper) postRestore(container *runc.Container, handleStarted zshim.HandleStartedFunc) {
	w.mu.Lock()
	p, _ := container.Process("")
	w.containers[container.ID] = container
	w.mu.Unlock()
	w.oomWatch(w.context, container)

	if handleStarted != nil {
		handleStarted(container, p)
	}
}

// exitPublisher propagates the exit of a restored process to the initial
// process before publishing it. The runtime waits on the initial process, but
// the task service only sets the restored process as exited. Every exit ends
// up as a published TaskExit, including exits that happen before the restored
// process is tracked as running, e.g. when it dies right after a restore.
type exitPublisher struct {
	shim.Publisher
	w *wrapper
}

func (p exitPublisher) Publish(ctx context.Context, topic string, event events.Event) error {
	if exit, ok := event.(*eventstypes.TaskExit); ok {
		if zeropodContainer, ok := p.w.getZeropodContainer(exit.ContainerID); ok {
			propagateExit(zeropodContainer.InitialProcess(), zeropodContainer.Process(), exit)
		}
	}
	return p.Publisher.Publish(ctx, topic, event)
}

func propagateExit(initial, current process.Process, exit *eventstypes.TaskExit) {
	if initial == nil || current == nil || current == initial ||
		exit.ID != exit.ContainerID || current.Pid() != int(exit.Pid) {
		return
	}
	initial.SetExited(int(exit.ExitStatus))
}

// cleanSandboxPin cleanes the eBPF pin path of the sandbox container.
func (w *wrapper) cleanSandboxPin(ctx context.Context, r *taskAPI.DeleteRequest) error {
	if r.ExecID != "" {
		return nil
	}
	container, err := w.getContainer(r.ID)
	if err != nil {
		return err
	}
	spec, err := zshim.GetSpec(container.Bundle)
	if err != nil {
		return err
	}
	cfg, err := v1.NewConfig(ctx, spec)
	if err != nil {
		return err
	}
	if cfg.ContainerType != containerTypeSandbox {
		return nil
	}
	if err := activator.CleanPinPath(container.Pid()); err != nil {
		return err
	}
	return nil
}

// oomWatch watches the container cgroup for oom events
func (w *wrapper) oomWatch(ctx context.Context, container *runc.Container) {
	switch cg := container.Cgroup().(type) {
	case cgroup1.Cgroup:
		if err := w.cg1oom.Add(container.ID, cg); err != nil {
			log.G(ctx).WithError(err).Error("add cg to OOM monitor")
		}
	case *cgroupsv2.Manager:
		allControllers, err := cg.RootControllers()
		if err != nil {
			log.G(ctx).WithError(err).Error("failed to get root controllers")
		} else {
			if err := cg.ToggleControllers(allControllers, cgroupsv2.Enable); err != nil {
				if userns.RunningInUserNS() {
					log.G(ctx).WithError(err).Debugf("failed to enable controllers (%v)", allControllers)
				} else {
					log.G(ctx).WithError(err).Errorf("failed to enable controllers (%v)", allControllers)
				}
			}
		}

		// the scaled down process never reached handleProcessExit, so the
		// watch of the cgroup the checkpoint destroyed is still registered.
		if err := w.cg2oom.Stop(container.ID); err != nil {
			log.G(ctx).WithError(err).WithField("container_id", container.ID).Error("failed to stop oom event watcher")
		}
		if err := w.cg2oom.Add(container.ID, container.Pid(), w.oomEvent); err != nil {
			log.G(ctx).WithError(err).WithField("container_id", container.ID).Error("failed to watch oom events")
		}
	}
}
