package node

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os/exec"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/laravel/zeropod/manager/nodekey"
)

type criuLazyPages struct {
	CheckpointPath string
	Address        string
	Port           int32
	PeerPin        string
}

func (ns *nodeService) newCriuLazyPages(ctx context.Context, r criuLazyPages) error {
	// the criu lazy-pages daemon would be able to connect directly to the page
	// server via TLS but in testing this has been proven to work very
	// unreliably. The root cause is unclear (gnutls?) but on arm64, TLS1.2
	// worked fine while TLS1.3 simply broke sometimes. On amd64 both are just
	// failing. The TLS handshake is successful but then CRIU fails with errors
	// like: CRIU fails with: Error (criu/page-xfer.c:1635): page-xfer: BUG
	//
	// so instead, we now also spawn a proxy on the dst side, which takes care
	// of TLS in Go and provides a plain local TCP socket for the lazy-pages
	// daemon to connect to.
	psp := newPageServerProxy(
		"127.0.0.1:0",
		net.JoinHostPort(r.Address, strconv.Itoa(int(r.Port))),
		nil,
		nodekey.VerifyPeer(ns.tlsConfig, r.PeerPin),
		ns.log,
	)
	pspContext, cancel := context.WithTimeout(context.Background(), ns.timeouts.PagesTransfer)
	if err := psp.Start(pspContext); err != nil {
		cancel()
		ns.log.Error("starting page server dst proxy", "error", err)
		return fmt.Errorf("starting page server dst proxy: %w", err)
	}
	args := []string{
		"-o", "/dev/stdout", "-v", "lazy-pages", "--images-dir",
		r.CheckpointPath, "--work-dir", r.CheckpointPath, "--page-server",
		"--address", "127.0.0.1", "--port", strconv.Itoa(psp.Port()),
	}
	cmd := exec.Command(CriuBin, args...)
	ns.log.Info("starting lazy pages daemon", "cmd", cmd.Args)
	execLogger := newExecLogger("criu-page-server", ns.log, slog.LevelDebug)
	cmd.Stderr = execLogger
	cmd.Stdout = execLogger
	if err := cmd.Start(); err != nil {
		cancel()
		return fmt.Errorf("error running lazy-pages daemon: %s", err)
	}
	go func() {
		if err := cmd.Wait(); err != nil {
			ns.log.Error("lazy-pages wait", "error", err)
		}
		cancel()
		if err := psp.Wait(); err != nil {
			ns.log.Error("page server dst proxy", "error", err)
		}
		ns.log.Info("page server dst proxy closed")
	}()
	return nil
}

type pageServerProxy struct {
	tlsListen, tlsBackend *tls.Config
	log                   *slog.Logger
	port                  int
	backendAddr           string
	listenAddr            string
	done                  chan struct{}
	err                   error
	listener              net.Listener
	authorize             func(ctx context.Context, peerPin string) error
}

// newPageServerProxy returns a TCP proxy for use with a criu page server
// listening on a local unix socket. As the page server is one-shot, the proxy
// will automatically stop after the first authorized client has disconnected.
// Depending on the passed in tlsListen/tlsBackend it will respectively listen
// for TLS or connect to a TLS backend. A nil config means it will listen on
// plain TCP and connect to a unix socket.
func newPageServerProxy(addr, backendAddr string, tlsListen, tlsBackend *tls.Config, log *slog.Logger) *pageServerProxy {
	psp := &pageServerProxy{
		log:         log.WithGroup("page-server-proxy"),
		tlsListen:   tlsListen,
		tlsBackend:  tlsBackend,
		listenAddr:  addr,
		backendAddr: backendAddr,
		done:        make(chan struct{}),
	}
	return psp
}

func (p *pageServerProxy) listen(network, laddr string) (net.Listener, error) {
	var listener net.Listener
	var err error
	if p.tlsListen != nil {
		p.log.Info("listening tls", "addr", p.listenAddr)
		listener, err = tls.Listen(network, laddr, p.tlsListen)
	} else {
		p.log.Info("listening tcp", "addr", p.listenAddr)
		listener, err = net.Listen(network, laddr)
	}
	if err != nil {
		return nil, err
	}

	addr, ok := listener.Addr().(*net.TCPAddr)
	if !ok {
		return nil, fmt.Errorf("addr is not a net.TCPAddr: %T", listener.Addr())
	}
	p.port = addr.Port

	return listener, nil
}

func (p *pageServerProxy) Start(ctx context.Context) error {
	listener, err := p.listen("tcp", p.listenAddr)
	if err != nil {
		return err
	}
	p.listener = listener

	go p.accept(ctx)
	go func() {
		<-ctx.Done()
		_ = p.listener.Close()
	}()
	return nil
}

// Port returns the port the proxy is listening on. Only set after Start() has
// returned.
func (p *pageServerProxy) Port() int {
	return p.port
}

// accept keeps accepting until the first authorized connection claims the
// proxy, so a client failing the handshake or authorization cannot use up the
// one-shot page server. Handshakes run concurrently so a stalling client does
// not block others.
func (p *pageServerProxy) accept(ctx context.Context) {
	defer func() { p.done <- struct{}{} }()
	var claimed atomic.Bool
	served := make(chan error, 1)
	for {
		conn, err := p.listener.Accept()
		if err != nil {
			if claimed.Load() {
				p.err = <-served
				return
			}
			if ctx.Err() != nil {
				p.err = ctx.Err()
				return
			}
			p.err = err
			return
		}
		go func() {
			if err := p.authenticate(ctx, conn); err != nil {
				p.log.Info("rejected page server client", "remote_addr", conn.RemoteAddr(), "error", err)
				_ = conn.Close()
				return
			}
			if !claimed.CompareAndSwap(false, true) {
				_ = conn.Close()
				return
			}
			_ = p.listener.Close()
			err := p.forward(ctx, conn)
			if err != nil {
				p.log.Info("handling request", "error", err)
			}
			served <- err
		}()
	}
}

func (p *pageServerProxy) authenticate(ctx context.Context, src net.Conn) error {
	p.log.Info("handling page server proxy connection", "remote_addr", src.RemoteAddr())
	conn, ok := src.(*tls.Conn)
	if !ok {
		return nil
	}
	if err := conn.HandshakeContext(ctx); err != nil {
		return fmt.Errorf("error during handshake: %w", err)
	}
	p.log.Info("handshake complete", "tls_version", tls.VersionName(conn.ConnectionState().Version))
	if p.authorize == nil {
		return nil
	}
	peerPin, err := nodekey.PeerPin(conn.ConnectionState())
	if err == nil {
		err = p.authorize(ctx, peerPin)
	}
	if err != nil {
		return fmt.Errorf("unauthorized page server client: %w", err)
	}
	p.log.Info("authorized page server client", "peer_key", peerPin)
	return nil
}

func (p *pageServerProxy) forward(ctx context.Context, src net.Conn) error {
	var target net.Conn
	var err error
	if p.tlsBackend != nil {
		target, err = tls.Dial("tcp", p.backendAddr, p.tlsBackend)
	} else {
		target, err = net.Dial("unix", p.backendAddr)
	}
	if err != nil {
		_ = src.Close()
		return fmt.Errorf("dialing target: %w", err)
	}

	if err := proxy(ctx, src, target); err != nil {
		return fmt.Errorf("proxy error: %w", err)
	}

	return nil
}

// Wait waits until the server is done handling a connection or the context is
// cancelled.
func (p *pageServerProxy) Wait() error {
	<-p.done
	p.log.Info("page server done")
	return p.err
}

// proxy just proxies between conn1 and conn2. If the ctx is cancelled, both
// sides of the connections are closed.
func proxy(ctx context.Context, conn1, conn2 net.Conn) error {
	//nolint:errcheck
	defer conn1.Close()
	//nolint:errcheck
	defer conn2.Close()

	done := make(chan struct{}, 1)
	errs := make(chan error, 1)
	go func() {
		copy(errs, conn1, conn2)
		done <- struct{}{}
	}()
	select {
	case err := <-errs:
		return err
	case <-done:
		return nil
	case <-ctx.Done():
		return nil
	}
}

func copy(errs chan error, conn1, conn2 net.Conn) {
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		if _, err := io.Copy(conn1, conn2); err != nil {
			errs <- err
		}
		closeWrite(conn1)
	}()
	go func() {
		defer wg.Done()
		if _, err := io.Copy(conn2, conn1); err != nil {
			errs <- err
		}
		closeWrite(conn2)
	}()

	wg.Wait()
}

func closeWrite(conn net.Conn) {
	switch c := conn.(type) {
	case *tls.Conn:
		_ = c.CloseWrite()
	case *net.TCPConn:
		_ = c.CloseWrite()
	case *net.UnixConn:
		_ = c.CloseWrite()
	default:
		_ = c.Close()
	}
}
