package shim

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/containerd/containerd/api/types"
	"github.com/containerd/containerd/v2/cmd/containerd-shim-runc-v2/process"
	runcC "github.com/containerd/go-runc"
	"github.com/containerd/log"
	"github.com/containerd/ttrpc"
	"github.com/laravel/zeropod/activator"
	nodev1 "github.com/laravel/zeropod/api/node/v1"
	v1 "github.com/laravel/zeropod/api/shim/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	evacTimeout        = time.Second * 10
	drainTimeout       = time.Minute
	drainCheckInterval = time.Second
)

func (c *Container) MigrationEnabled() bool {
	return c.cfg.AnyMigrationEnabled()
}

func (c *Container) Evac(ctx context.Context, scaledDown bool) error {
	var err error
	c.evacuation.Do(func() {
		if scaledDown {
			defer func() {
				log.G(ctx).Info("migration done, starting drain")
				c.startConnectionDrain()
				c.evacDrainStarted.Store(true)
			}()
			err = c.evacScaledDown(ctx)
			return
		}

		if !c.cfg.LiveMigrationEnabled() {
			log.G(ctx).Debug("live migration is not enabled, aborting evac")
			return
		}

		defer cleanupEvacFiles(ctx, c.ID())
		err = c.evac(ctx)
		if err != nil {
			b, err := os.ReadFile(filepath.Join(nodev1.WorkDirPath(c.ID()), "dump.log"))
			if err != nil {
				log.G(ctx).Errorf("error reading dump.log: %s", err)
			}
			log.G(ctx).Errorf("dump.log: %s", b)
		}
	})
	return err
}

func (c *Container) evac(ctx context.Context) error {
	conn, err := net.Dial("unix", nodev1.SocketPath)
	if err != nil {
		return fmt.Errorf("dialing node service: %w", err)
	}
	//nolint:errcheck
	defer conn.Close()

	evacReq := &nodev1.EvacRequest{
		PodInfo: &nodev1.PodInfo{
			Name:          c.cfg.PodName,
			Namespace:     c.cfg.PodNamespace,
			ContainerName: c.cfg.ContainerName,
		},
		MigrationInfo: &nodev1.MigrationInfo{
			LiveMigration: true,
			ImageId:       c.ID(),
		},
	}
	log.G(ctx).Info("making evac preparation request")
	nodeClient := nodev1.NewNodeClient(ttrpc.NewClient(conn))
	if _, err := nodeClient.PrepareEvac(ctx, evacReq); err != nil {
		return fmt.Errorf("requesting evac: %w", err)
	}

	initProcess, ok := c.process.(*process.Init)
	if !ok {
		return fmt.Errorf("process is not of type %T, got %T", process.Init{}, c.process)
	}

	nodeImagePath := nodev1.ImagePath(c.ID())
	if err := os.MkdirAll(nodeImagePath, os.ModePerm); err != nil {
		return fmt.Errorf("creating images path: %w", err)
	}

	log.G(ctx).Infof("checkpointing process %d of container to %s", c.process.Pid(), nodev1.SnapshotPath(c.ID()))

	statusRead, statusWrite, err := os.Pipe()
	if err != nil {
		return fmt.Errorf("unable to create pipe: %w", err)
	}
	//nolint:errcheck
	defer statusRead.Close()
	errChan := make(chan error, 1)
	lazyStarted := make(chan bool, 1)
	done := make(chan bool, 1)
	checkpointCtx, cancelCheckpoint := context.WithCancel(ctx)
	defer cancelCheckpoint()
	var pausedAt time.Time
	go waitForStatus(ctx, lazyStarted, errChan, statusRead)
	go func(errChan chan error) {
		//nolint:errcheck
		defer statusWrite.Close()
		pausedAt = time.Now()
		if err := initProcess.Runtime().Checkpoint(
			checkpointCtx, c.ID(), &runcC.CheckpointOpts{
				ImagePath:                nodev1.SnapshotPath(c.ID()),
				CriuPageServer:           fmt.Sprintf("%s:12345", nodev1.LazyPagesSocket(c.ID())),
				AllowOpenTCP:             false,
				AllowExternalUnixSockets: true,
				AllowTerminal:            false,
				FileLocks:                true,
				EmptyNamespaces:          []string{},
				WorkDir:                  nodev1.WorkDirPath(c.ID()),
				LazyPages:                true,
				StatusFile:               statusWrite,
				ExtraArgs:                c.checkpointExtraArgs(),
			}); err != nil {
			errChan <- err
			return
		}
		log.G(ctx).Info("done checkpointing")
		done <- true
	}(errChan)
	for {
		select {
		case <-time.After(evacTimeout):
			cancelCheckpoint()
			if err := abortPageServer(c.ID()); err != nil {
				return fmt.Errorf("timeout checkpointing container: %w", err)
			}
			return fmt.Errorf("timeout checkpointing container")
		case err := <-errChan:
			return fmt.Errorf("failed checkpointing: %w", err)
		case <-lazyStarted:
			log.G(ctx).Info("successful started lazy checkpointing")
			if err := c.prepareMigrateData(); err != nil {
				abortEvac(ctx, nodeClient, evacReq)
				cancelCheckpoint()
				if abortErr := abortPageServer(c.ID()); abortErr != nil {
					log.G(ctx).WithError(abortErr).Error("aborting lazy checkpoint failed")
				}
				return err
			}

			log.G(ctx).Infof("making evac request with image ID: %s", c.ID())
			evacReq.MigrationInfo.PausedAt = timestamppb.New(pausedAt)
			if _, err := nodeClient.Evac(ctx, evacReq); err != nil {
				return fmt.Errorf("requesting evac: %w", err)
			}
		case <-done:
			// once checkpointed, consider the container scaled down to ensure
			// proper exit cleanup
			c.setPhase(v1.ContainerPhase_SCALED_DOWN, 0)
			log.G(ctx).Info("done case")
			return nil
		}
	}
}

// abortPageServer sends garbage to the page server as cancelling the context
// does not abort a lazy checkpoint.
// TODO: maybe there is some graceful abort command we can send to the page server?
func abortPageServer(containerID string) error {
	conn, err := net.Dial("unix", nodev1.LazyPagesSocket(containerID))
	if err != nil {
		return fmt.Errorf("dialing page server: %w", err)
	}
	//nolint:errcheck
	defer conn.Close()
	if _, err := conn.Write([]byte("abort")); err != nil {
		return fmt.Errorf("writing to page server: %w", err)
	}
	return nil
}

// abortEvac only logs errors as the restore side times out eventually anyway.
func abortEvac(ctx context.Context, nodeClient nodev1.NodeService, evacReq *nodev1.EvacRequest) {
	if _, err := nodeClient.AbortEvac(ctx, evacReq); err != nil {
		log.G(ctx).WithError(err).Error("aborting evac failed")
	}
}

func cleanupEvacFiles(ctx context.Context, containerID string) {
	if err := os.Remove(nodev1.LazyPagesSocket(containerID)); err != nil {
		log.G(ctx).WithError(err).Warn("cleaning up lazy pages socket")
	}
	if err := os.RemoveAll(nodev1.ImagePath(containerID)); err != nil {
		log.G(ctx).WithError(err).Warn("cleaning up checkpoint image")
	}
}

func waitForStatus(ctx context.Context, done chan bool, errChan chan error, status *os.File) {
	log.G(ctx).Info("reading status file")
	data := make([]byte, 1)
	if _, err := status.Read(data); err != nil {
		// EOF means criu exited without signalling lazy-pages readiness, the
		// checkpoint goroutine reports that failure.
		if err != io.EOF {
			errChan <- err
		}
		return
	}
	log.G(ctx).Infof("read something: %s, we are done", data)
	done <- true
}

func (c *Container) evacScaledDown(ctx context.Context) error {
	conn, err := net.Dial("unix", nodev1.SocketPath)
	if err != nil {
		return fmt.Errorf("dialing node service: %w", err)
	}
	//nolint:errcheck
	defer conn.Close()

	ports := []int32{}
	for _, p := range c.cfg.Ports {
		ports = append(ports, int32(p))
	}
	evacReq := &nodev1.EvacRequest{
		PodInfo: &nodev1.PodInfo{
			Name:          c.cfg.PodName,
			Namespace:     c.cfg.PodNamespace,
			ContainerName: c.cfg.ContainerName,
			Ports:         ports,
		},
		MigrationInfo: &nodev1.MigrationInfo{
			LiveMigration: false,
			ImageId:       c.ID(),
			PausedAt:      timestamppb.Now(),
		},
	}
	log.G(ctx).Info("making evac preparation request")
	nodeClient := nodev1.NewNodeClient(ttrpc.NewClient(conn))
	if _, err := nodeClient.PrepareEvac(ctx, evacReq); err != nil {
		return fmt.Errorf("requesting evac: %w", err)
	}

	// lock CheckpointRestore until the evac is done
	c.CheckpointRestore.Lock()
	defer c.CheckpointRestore.Unlock()

	// container has been restored in the meantime, abort the evac
	if !c.ScaledDown() {
		abortEvac(ctx, nodeClient, evacReq)
		return fmt.Errorf("aborting evac as container was restored in the meantime")
	}

	if err := c.prepareMigrateData(); err != nil {
		abortEvac(ctx, nodeClient, evacReq)
		return err
	}
	if _, err := nodeClient.Evac(ctx, evacReq); err != nil {
		return fmt.Errorf("requesting evac: %w", err)
	}
	return nil
}

func (c *Container) prepareMigrateData() error {
	if c.cfg.DisableMigrateData {
		return nil
	}
	if err := moveUpperDirToImage(c.ID(), c.rootfs); err != nil {
		return fmt.Errorf("adding container data to image: %w", err)
	}
	return nil
}

// moveUpperDirToImage finds the upper directory of the container and moves it
// to the snapshot upper dir to be transferred by the evac. Only call this once
// the container is either stopped or frozen.
func moveUpperDirToImage(containerID string, rootfs []*types.Mount) error {
	upper, err := upperDir(rootfs)
	if err != nil {
		return fmt.Errorf("finding upper storage dir: %w", err)
	}
	to := nodev1.UpperPath(containerID)
	if err := os.MkdirAll(to, 0644); err != nil {
		return err
	}

	return renameAllSubDirs(upper, to)
}

// MoveImageToUpperDir does the same as moveUpperDirToImage but in reverse.
// Call it before the rootfs is mounted.
func MoveImageToUpperDir(imageDir string, rootfs []*types.Mount) error {
	// nothing to restore if the container has not been migrated or the
	// image does not contain any data.
	if imageDir == "" {
		return nil
	}
	from := filepath.Join(imageDir, nodev1.UpperSuffix)
	if _, err := os.Stat(from); errors.Is(err, fs.ErrNotExist) {
		return nil
	}

	upper, err := upperDir(rootfs)
	if err != nil {
		return fmt.Errorf("finding upper storage dir: %w", err)
	}

	if err := renameAllSubDirs(from, upper); err != nil {
		if clearErr := clearDir(upper); clearErr != nil {
			return errors.Join(err, fmt.Errorf("clearing upper dir: %w", clearErr))
		}
		return err
	}
	return nil
}

func clearDir(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	var errs []error
	for _, e := range entries {
		errs = append(errs, os.RemoveAll(filepath.Join(dir, e.Name())))
	}
	return errors.Join(errs...)
}

func renameAllSubDirs(from, to string) error {
	dirs, err := os.ReadDir(from)
	if err != nil {
		return err
	}

	var errs []error
	for _, dir := range dirs {
		errs = append(errs, os.Rename(filepath.Join(from, dir.Name()), filepath.Join(to, dir.Name())))
	}

	return errors.Join(errs...)
}

// upperDir returns the writable directory of the container from the rootfs
// mounts returned by the snapshotter.
func upperDir(rootfs []*types.Mount) (string, error) {
	if len(rootfs) == 0 {
		return "", errors.New("no rootfs mounts")
	}
	m := rootfs[len(rootfs)-1]
	var dir string
	switch path.Base(m.Type) {
	case "overlay":
		for _, opt := range m.Options {
			if v, ok := strings.CutPrefix(opt, "upperdir="); ok {
				dir = v
			}
		}
		if dir == "" {
			return "", errors.New("overlay rootfs mount has no upperdir option")
		}
	case "bind":
		if len(rootfs) != 1 {
			return "", fmt.Errorf("unsupported bind rootfs with %d mounts", len(rootfs))
		}
		dir = m.Source
	default:
		return "", fmt.Errorf("unsupported rootfs mount type %q", m.Type)
	}
	// templated paths are only resolved when mounting
	if strings.Contains(dir, "{{") {
		return "", fmt.Errorf("unsupported templated upper dir %q", dir)
	}
	return dir, nil
}

func (c *Container) startConnectionDrain() {
	c.drainStartTime = time.Now()
	c.checkConnectionDrainIn(drainCheckInterval, drainTimeout)
}

func (c *Container) checkConnectionDrainIn(in time.Duration, timeout time.Duration) {
	if c.drainTimer != nil {
		c.drainTimer.Stop()
	}
	if c.drainTimer == nil {
		c.drainTimer = time.AfterFunc(in, func() {
			c.handleDrainCheck(in, timeout)
		})
		return
	}
	c.drainTimer.Reset(in)
}

func (c *Container) handleDrainCheck(in time.Duration, timeout time.Duration) {
	if time.Now().After(c.drainStartTime.Add(timeout)) {
		log.G(c.context).Info("drain timed out")
		c.ExitOK(c.context)
		return
	}
	lastConnect := c.activator.ForwardLastConnect()
	if time.Since(lastConnect) < drainCheckInterval {
		log.G(c.context).Infof("last forward connect was %s ago, delaying drain", time.Since(lastConnect))
		c.checkConnectionDrainIn(in, timeout)
		return
	}
	var last time.Time
	var err error
	for _, port := range c.cfg.Ports {
		last, err = c.activator.LastActivity(port)
		if err != nil {
			if errors.Is(err, activator.NoActivityRecordedErr{}) {
				continue
			}
			log.G(c.context).Warnf("error checking for activity during drain: %s", err)
			c.ExitOK(c.context)
			return
		}
		if time.Since(last) < drainCheckInterval {
			log.G(c.context).Infof("last activity was %s ago, waiting for drain to complete", time.Since(last))
			c.checkConnectionDrainIn(in, timeout)
			return
		}
	}
	log.G(c.context).Infof("no activity detected in %s, completed drain", drainCheckInterval)
	c.ExitOK(c.context)
}
