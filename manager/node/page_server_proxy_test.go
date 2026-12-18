package node

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/laravel/zeropod/manager/nodekey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPageServerProxy(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "psp.sock")

	l, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}

	caCertPool := x509.NewCertPool()
	ca, serverCert, clientCert := prepareTLS(t)
	caCertPool.AddCert(ca)
	tlsConfig := ServerTLSConfig(caCertPool, serverCert)
	psp := newPageServerProxy("127.0.0.1:0", socket, tlsConfig, nil, slog.Default())
	psp.authorize = allowPin(certPin(t, clientCert))

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
	defer cancel()
	if err := psp.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("started server on port %d", psp.Port())

	dial := tls.Dialer{
		Config: &tls.Config{
			Certificates: []tls.Certificate{clientCert},
			RootCAs:      caCertPool,
		},
	}

	conn, err := dial.DialContext(ctx, "tcp", fmt.Sprintf("127.0.0.1:%d", psp.Port()))
	if err != nil {
		t.Fatal(err)
	}

	sockConn, err := l.Accept()
	if err != nil {
		t.Fatal(err)
	}
	//nolint:errcheck
	go io.Copy(sockConn, sockConn)

	testData := []byte("fooo")
	_, err = conn.Write(testData)
	assert.NoError(t, err)
	buf := make([]byte, len(testData))
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatal("error reading from proxy connection")
	}
	t.Logf("read %d bytes", n)

	if !bytes.Equal(buf, testData) {
		t.Fatalf("read data %q does not equal test data %q", buf, testData)
	}

	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if err := sockConn.Close(); err != nil {
		t.Fatal(err)
	}

	if err := psp.Wait(); err != nil {
		t.Fatal(err)
	}
}

func prepareTLS(t *testing.T) (*x509.Certificate, tls.Certificate, tls.Certificate) {
	caCert, err := GenCert(nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	ca, err := x509.ParseCertificate(caCert.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}

	serverCert, err := GenCert(ca, caCert.PrivateKey.(ed25519.PrivateKey), net.ParseIP("127.0.0.1"))
	if err != nil {
		t.Fatal(err)
	}

	clientCert, err := GenCert(ca, caCert.PrivateKey.(ed25519.PrivateKey), net.ParseIP("127.0.0.2"))
	if err != nil {
		t.Fatal(err)
	}

	return ca, serverCert, clientCert
}

func certPin(t *testing.T, cert tls.Certificate) string {
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	require.NoError(t, err)
	return nodekey.Pin(leaf)
}

func allowPin(allowed string) func(context.Context, string) error {
	return func(_ context.Context, peerPin string) error {
		if peerPin != allowed {
			return errors.New("peer key not allowed")
		}
		return nil
	}
}

func TestPageServerProxyUnauthorized(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "psp.sock")
	l, err := net.Listen("unix", socket)
	require.NoError(t, err)

	caCertPool := x509.NewCertPool()
	ca, serverCert, clientCert := prepareTLS(t)
	caCertPool.AddCert(ca)
	psp := newPageServerProxy("127.0.0.1:0", socket, ServerTLSConfig(caCertPool, serverCert), nil, slog.Default())
	psp.authorize = allowPin(certPin(t, clientCert))

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
	defer cancel()
	require.NoError(t, psp.Start(ctx))
	addr := fmt.Sprintf("127.0.0.1:%d", psp.Port())

	// a client with a valid certificate of the shared CA, but its key is not
	// the one pinned for the target node.
	unauthorized := tls.Dialer{Config: &tls.Config{Certificates: []tls.Certificate{serverCert}, RootCAs: caCertPool}}
	conn, err := unauthorized.DialContext(ctx, "tcp", addr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	// the server closes the connection without proxying any data
	_, err = conn.Read(make([]byte, 1))
	assert.Error(t, err)

	// and never connected to the backend socket
	require.NoError(t, l.(*net.UnixListener).SetDeadline(time.Now().Add(100*time.Millisecond)))
	_, err = l.Accept()
	assert.ErrorIs(t, err, os.ErrDeadlineExceeded)

	// the rejected client did not use up the proxy for the authorized one
	authorized := tls.Dialer{Config: &tls.Config{Certificates: []tls.Certificate{clientCert}, RootCAs: caCertPool}}
	conn, err = authorized.DialContext(ctx, "tcp", addr)
	require.NoError(t, err)
	require.NoError(t, l.(*net.UnixListener).SetDeadline(time.Now().Add(time.Second)))
	sockConn, err := l.Accept()
	require.NoError(t, err)
	require.NoError(t, conn.Close())
	require.NoError(t, sockConn.Close())
	assert.NoError(t, psp.Wait())
}
