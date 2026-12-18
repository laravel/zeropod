package image_test

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	imagev1 "github.com/laravel/zeropod/api/image/v1"
	nodev1 "github.com/laravel/zeropod/api/node/v1"
	"github.com/laravel/zeropod/manager/image"
	"github.com/laravel/zeropod/manager/node"
	"github.com/laravel/zeropod/manager/nodekey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

const (
	testImageID   = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	testImageSize = 16 << 20
)

// testCA issues certificates the same way as the managers do with the shared
// CA.
type testCA struct {
	ca   *x509.Certificate
	key  crypto.Signer
	pool *x509.CertPool
}

func newTestCA(t *testing.T) *testCA {
	caCert, err := node.GenCert(nil, nil)
	require.NoError(t, err)
	ca, err := x509.ParseCertificate(caCert.Certificate[0])
	require.NoError(t, err)
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	return &testCA{ca: ca, key: caCert.PrivateKey.(crypto.Signer), pool: pool}
}

// nodeTLS returns the TLS config of a manager with ip and the pin of its key.
func (c *testCA) nodeTLS(t *testing.T, ip string) (*tls.Config, string) {
	cert, err := node.GenCert(c.ca, c.key, net.ParseIP(ip))
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	require.NoError(t, err)
	return node.ServerTLSConfig(c.pool, cert), nodekey.Pin(leaf)
}

type testImageService struct {
	addr      string
	ca        *testCA
	serverPin string
	// clientTLS is allowed to pull the test image
	clientTLS *tls.Config
	data      []byte
}

// startImageService writes a test image and serves it. Only the client in the
// returned clientTLS is allowed to pull it.
func startImageService(t *testing.T) testImageService {
	nodev1.SetImageBasePath(t.TempDir())
	snapshot := nodev1.SnapshotPath(testImageID)
	require.NoError(t, os.MkdirAll(snapshot, os.ModePerm))
	// incompressible data so the image spans many chunks
	data := make([]byte, testImageSize)
	_, err := rand.Read(data)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(snapshot, "pages-1.img"), data, 0o644))

	// both sides use the same mTLS setup as the managers
	ca := newTestCA(t)
	serverTLS, serverPin := ca.nodeTLS(t, "127.0.0.1")
	clientTLS, clientPin := ca.nodeTLS(t, "127.0.0.2")
	authorize := func(_ context.Context, peerPin, imageID string) error {
		if peerPin != clientPin || imageID != testImageID {
			return errors.New("no matching migration")
		}
		return nil
	}

	is, err := image.NewImageService(slog.Default(), serverTLS, "test", "127.0.0.1:0", authorize)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go is.Start(ctx)

	return testImageService{
		addr:      net.JoinHostPort("127.0.0.1", strconv.Itoa(is.Port())),
		ca:        ca,
		serverPin: serverPin,
		clientTLS: clientTLS,
		data:      data,
	}
}

func TestPullImageUnauthorized(t *testing.T) {
	// a client with a certificate signed by the shared CA, but a key that is
	// not pinned to the target node of a migration.
	svc := startImageService(t)
	otherTLS, _ := svc.ca.nodeTLS(t, "127.0.0.3")
	_, err := image.NewClient(otherTLS).Pull(context.Background(), svc.addr, svc.serverPin, testImageID, t.TempDir())
	require.Error(t, err)
	assert.Equal(t, codes.PermissionDenied, status.Code(err))
}

func TestPullImageWrongServerKey(t *testing.T) {
	// the server presents a valid certificate of the shared CA, but not with
	// the key pinned for the source node.
	svc := startImageService(t)
	_, otherPin := svc.ca.nodeTLS(t, "127.0.0.1")
	_, err := image.NewClient(svc.clientTLS).Pull(context.Background(), svc.addr, otherPin, testImageID, t.TempDir())
	require.Error(t, err)
	assert.ErrorContains(t, err, "does not match pinned key")
}

func TestPullImageSlowConsumer(t *testing.T) {
	svc := startImageService(t)
	conn, err := grpc.NewClient(svc.addr, grpc.WithTransportCredentials(credentials.NewTLS(svc.clientTLS)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	stream, err := imagev1.NewImageServiceClient(conn).PullImage(context.Background(), &imagev1.PullImageRequest{ImageId: testImageID})
	require.NoError(t, err)
	total := 0
	for i := 0; ; i++ {
		img, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		total += len(img.ImageData)
		// stall for longer than the 1s after which ttrpc used to fail the
		// stream, simulating a slow extraction
		if i == 0 {
			time.Sleep(2 * time.Second)
		}
	}
	assert.Greater(t, total, testImageSize)
}
