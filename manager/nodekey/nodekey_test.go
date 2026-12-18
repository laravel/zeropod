package nodekey

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func selfSigned(t *testing.T) tls.Certificate {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "test"},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, priv)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv, Leaf: leaf}
}

func TestPin(t *testing.T) {
	a, b := selfSigned(t), selfSigned(t)
	assert.Equal(t, Pin(a.Leaf), Pin(a.Leaf))
	assert.NotEqual(t, Pin(a.Leaf), Pin(b.Leaf))
	assert.Regexp(t, "^sha256:[0-9a-f]{64}$", Pin(a.Leaf))
}

func TestPublishAndGet(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	kube := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Annotations: map[string]string{"other": "value"}}},
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-b"}},
	).Build()
	ctx := context.Background()

	_, err := Get(ctx, kube, "node-a")
	assert.ErrorContains(t, err, "no published key")
	_, err = Get(ctx, kube, "")
	assert.Error(t, err)

	require.NoError(t, Publish(ctx, kube, "node-a", "sha256:aa"))
	pin, err := Get(ctx, kube, "node-a")
	require.NoError(t, err)
	assert.Equal(t, "sha256:aa", pin)

	// other annotations are kept and a new key replaces the old one
	require.NoError(t, Publish(ctx, kube, "node-a", "sha256:bb"))
	node := &corev1.Node{}
	require.NoError(t, kube.Get(ctx, types.NamespacedName{Name: "node-a"}, node))
	assert.Equal(t, map[string]string{"other": "value", Annotation: "sha256:bb"}, node.Annotations)

	// nodes without annotations
	require.NoError(t, Publish(ctx, kube, "node-b", "sha256:cc"))
	pin, err = Get(ctx, kube, "node-b")
	require.NoError(t, err)
	assert.Equal(t, "sha256:cc", pin)
}

func TestVerifyPeer(t *testing.T) {
	server := selfSigned(t)
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{server}})
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			_ = conn.(*tls.Conn).Handshake()
			_ = conn.Close()
		}
	}()

	// the self-signed certificates are trusted, only the pin decides
	pool := x509.NewCertPool()
	pool.AddCert(server.Leaf)
	base := &tls.Config{RootCAs: pool}
	dial := func(cfg *tls.Config) error {
		conn, err := tls.Dial("tcp", listener.Addr().String(), cfg)
		if err == nil {
			_ = conn.Close()
		}
		return err
	}

	assert.NoError(t, dial(VerifyPeer(base, Pin(server.Leaf))))
	assert.Error(t, dial(VerifyPeer(base, "")))
	assert.Nil(t, base.VerifyConnection)
}
