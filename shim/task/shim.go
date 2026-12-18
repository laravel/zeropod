package task

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"path/filepath"

	bootapi "github.com/containerd/containerd/api/runtime/bootstrap/v1"
	"github.com/containerd/containerd/v2/pkg/shim"
	"github.com/containerd/containerd/v2/version"
	"github.com/containerd/log"
	"github.com/containerd/ttrpc"
	v1 "github.com/laravel/zeropod/api/shim/v1"
)

func shimSocketAddress(containerdSocket string) string {
	return fmt.Sprintf("unix://%s.sock", filepath.Join(v1.ShimSocketPath, path.Base(containerdSocket)))
}

func shimID() (string, error) {
	address, err := shim.ReadAddress("address")
	if err == nil {
		return address, nil
	}

	path, err := filepath.Abs("bootstrap.json")
	if err != nil {
		return "", fmt.Errorf("reading bootstrap.json: %w", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("reading bootstrap.json: %w", err)
	}
	var params bootapi.BootstrapResult
	if err := json.Unmarshal(data, &params); err != nil {
		return "", fmt.Errorf("unmarshalling bootstrap.json: %w", err)
	}

	return filepath.Base(params.Address), nil
}

func startShimServer(ctx context.Context, id string, task *wrapper) {
	socket := shimSocketAddress(id)
	listener, err := shim.NewSocket(socket)
	if err != nil {
		if !shim.SocketEaddrinuse(err) {
			log.G(ctx).WithError(err).Error("listening to socket")
			return
		}

		if shim.CanConnect(socket) {
			log.G(ctx).Debug("shim socket already exists, skipping server start")
			return
		}

		if err := shim.RemoveSocket(socket); err != nil {
			log.G(ctx).WithError(err).Error("remove pre-existing socket")
		}

		listener, err = shim.NewSocket(socket)
		if err != nil {
			log.G(ctx).WithError(err).Error("failed to create shim listener")
		}
	}

	log.G(ctx).WithField("version", version.Version).WithField("socket", socket).Infof("starting shim server")
	// write shim address to filesystem
	if err := v1.WriteAddress("shim_address", socket); err != nil {
		log.G(ctx).WithError(err).Errorf("failed to write shim address")
		return
	}

	s, err := ttrpc.NewServer()
	if err != nil {
		log.G(ctx).WithError(err).Errorf("failed to create ttrpc server")
		return
	}
	defer func() {
		_ = s.Close()
		_ = listener.Close()
		_ = os.Remove(socket)
	}()

	v1.RegisterShimService(s, &shimService{task: task})

	go func() {
		if err := s.Serve(ctx, listener); err != nil {
			log.G(ctx).WithError(err).Error("serving shim service")
		}
	}()

	<-ctx.Done()

	log.G(ctx).Info("stopping shim server")
}

// shimService is an extension to the shim task service to provide
// zeropod-specific functions like metrics.
type shimService struct {
	task *wrapper
}

// SubscribeStatus watches for shim events.
func (s *shimService) SubscribeStatus(ctx context.Context, _ *v1.SubscribeStatusRequest, srv v1.Shim_SubscribeStatusServer) error {
	for {
		select {
		case msg := <-s.task.zeropodEvents:
			if err := srv.Send(msg); err != nil {
				log.G(ctx).Errorf("unable to send event message: %s", err)
			}
		case <-ctx.Done():
			return nil
		}
	}
}

// GetStatus returns the status of a zeropod container.
func (s *shimService) GetStatus(ctx context.Context, req *v1.ContainerRequest) (*v1.ContainerStatus, error) {
	container, ok := s.task.getZeropodContainer(req.Id)
	if !ok {
		return nil, fmt.Errorf("could not find zeropod container with id: %s", req.Id)
	}

	return container.Status(), nil
}

// Metrics returns metrics of the zeropod shim instance.
func (s *shimService) Metrics(context.Context, *v1.MetricsRequest) (*v1.MetricsResponse, error) {
	s.task.mut.Lock()
	defer s.task.mut.Unlock()
	containerMetrics := []*v1.ContainerMetrics{}
	for _, container := range s.task.zeropodContainers {
		containerMetrics = append(containerMetrics, container.GetMetrics())
	}
	return &v1.MetricsResponse{Metrics: containerMetrics}, nil
}
