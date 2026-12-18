package reuse

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/cilium/ebpf"
	"github.com/containerd/cgroups/v3/cgroup2"
	"github.com/containerd/log"
	"github.com/containernetworking/plugins/pkg/ns"
	"github.com/laravel/zeropod/activator"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type testCase struct {
	parallelReqs           int
	expectedBody           string
	expectedCode           int
	cycles                 int
	expectLastActivity     bool
	trackerIgnoreLocalhost bool
	kubeletAddr            *netip.Addr
	networks               []activator.Network
	forwardToFunc          func(t *testing.T, port int) (string, *httptest.Server)
	expectMissingPort      bool
	disableRedirects       bool
}

func TestReuseActivator(t *testing.T) {
	if os.Getenv("IN_NET_PID_NS") == "1" {
		listenAndServe(t)
		return
	}

	require.NoError(t, activator.MountBPFFS(activator.BPFFSPath))
	nn, err := ns.GetCurrentNS()
	require.NoError(t, err)

	c := &http.Client{
		Timeout: time.Second,
		Transport: &http.Transport{
			DisableKeepAlives: true,
		},
	}

	tests := map[string]testCase{
		"ipv4": {
			parallelReqs:       1,
			cycles:             1,
			expectedBody:       "app",
			expectedCode:       http.StatusOK,
			expectLastActivity: true,
			networks:           []activator.Network{activator.NetworkTCP4},
		},
		"ipv6 only": {
			parallelReqs:       1,
			cycles:             1,
			expectedBody:       "app",
			expectedCode:       http.StatusOK,
			expectLastActivity: true,
			networks:           []activator.Network{activator.NetworkTCP6ONLY},
		},
		"100 in parallel": {
			parallelReqs:       100,
			cycles:             1,
			expectedBody:       "app",
			expectedCode:       http.StatusOK,
			expectLastActivity: true,
			networks:           []activator.Network{activator.NetworkTCPAny},
		},
		"ignore activity from localhost v4": {
			parallelReqs:           1,
			cycles:                 1,
			expectedBody:           "app",
			expectedCode:           http.StatusOK,
			expectLastActivity:     false,
			trackerIgnoreLocalhost: true,
			networks:               []activator.Network{activator.NetworkTCP4},
		},
		"ignore activity from localhost v6": {
			parallelReqs:           1,
			cycles:                 1,
			expectedBody:           "app",
			expectedCode:           http.StatusOK,
			expectLastActivity:     false,
			trackerIgnoreLocalhost: true,
			networks:               []activator.Network{activator.NetworkTCPAny},
		},
		"ignore kubelet traffic ipv4": {
			parallelReqs:       1,
			cycles:             1,
			expectedBody:       "ok\n",
			expectedCode:       http.StatusOK,
			expectLastActivity: false,
			kubeletAddr:        new(netip.MustParseAddr("127.0.0.1")),
			networks:           []activator.Network{activator.NetworkTCP4},
		},
		"ignore kubelet traffic ipv6": {
			parallelReqs:       1,
			cycles:             1,
			expectedBody:       "ok\n",
			expectedCode:       http.StatusOK,
			expectLastActivity: false,
			kubeletAddr:        new(netip.MustParseAddr("::1")),
			networks:           []activator.Network{activator.NetworkTCPAny},
		},
		"kubelet traffic reaches app after disabling redirects": {
			parallelReqs:       1,
			cycles:             1,
			expectedBody:       "app",
			expectedCode:       http.StatusOK,
			expectLastActivity: false,
			kubeletAddr:        new(netip.MustParseAddr("127.0.0.1")),
			networks:           []activator.Network{activator.NetworkTCP4},
			disableRedirects:   true,
		},
		"forward": {
			parallelReqs:       1,
			cycles:             1,
			expectedBody:       "hello from another server",
			expectedCode:       http.StatusOK,
			expectLastActivity: true,
			networks:           []activator.Network{activator.NetworkTCP4},
			forwardToFunc: func(t *testing.T, port int) (string, *httptest.Server) {
				ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					_, err := fmt.Fprint(w, "hello from another server")
					assert.NoError(t, err)
				}))
				// usually forwarding happens to a different pod IP, to simulate
				// that we just use a different localhost IP
				l, err := net.Listen("tcp4", fmt.Sprintf("127.0.0.2:%d", port))
				if err != nil {
					t.Fatal(err)
				}
				assert.NoError(t, ts.Listener.Close())
				ts.Listener = l
				ts.Start()
				return "127.0.0.2", ts
			},
		},
		"cycles": {
			parallelReqs:       1,
			cycles:             10,
			expectedBody:       "app",
			expectedCode:       http.StatusOK,
			expectLastActivity: true,
			networks:           []activator.Network{activator.NetworkTCPAny},
		},
		"ipv4 and ipv6": {
			parallelReqs:       1,
			cycles:             1,
			expectedBody:       "app",
			expectedCode:       http.StatusOK,
			expectLastActivity: true,
			networks:           []activator.Network{activator.NetworkTCPAny},
		},
		"missing port": {
			networks:          []activator.Network{activator.NetworkTCP4, activator.NetworkTCP6ONLY},
			expectMissingPort: true,
		},
	}
	wg := sync.WaitGroup{}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			port, err := activator.FreePort()
			require.NoError(t, err)
			require.NoError(t, log.SetLevel(log.DebugLevel.String()))
			ctx, cancel := context.WithCancel(t.Context())

			// disable fdleaks check for forward test
			if name != "forward" {
				defer checkFDLeaks(t)()
			}
			s, err := New(ctx, nn, "/sys/fs/cgroup", trackerInterface("lo"))
			require.NoError(t, err)

			cmd, err := runApp(t, port, tc.networks...)
			require.NoError(t, err)
			fmt.Printf("app pid %d\n", cmd.Process.Pid)

			require.NoError(t, s.Reload(
				ProbeAddr(tc.kubeletAddr),
				TrackerIgnoreLocalhost(tc.trackerIgnoreLocalhost),
				// TODO: not sure why but the socket migration breaks when we
				// run the app in the hook itself
				RestoreHook(func() (int, error) {
					time.Sleep(time.Millisecond * 10)
					return cmd.Process.Pid, nil
				}),
				ConnectTimeout(time.Minute),
			))

			t.Cleanup(func() {
				cancel()
			})

			listeners := activator.Listeners{}
			for _, net := range tc.networks {
				listeners = append(listeners, activator.Listener{Port: uint16(port), Network: net})
			}
			if tc.expectMissingPort {
				missingPort, err := activator.FreePort()
				require.NoError(t, err)
				listeners = append(listeners, activator.Listener{Port: uint16(missingPort), Network: activator.NetworkTCP4})
				err = s.Start(ctx, os.Getpid(), listeners, false)
				assert.ErrorIs(t, err, activator.ErrExpectedListeningSockets)
				assert.False(t, s.Started())
				cancel()
				s.Stop(ctx)
				assert.NoError(t, cmd.Process.Kill())
				_ = cmd.Wait()
				return
			}
			require.NoError(t, s.Start(ctx, os.Getpid(), listeners, true))
			if tc.forwardToFunc != nil {
				addr, ts := tc.forwardToFunc(t, port)
				//nolint:errcheck
				defer ts.Close()
				assert.NoError(t, s.ForwardToTarget(ctx, addr))
				assert.NoError(t, s.Reload(RestoreHook(func() (int, error) { return 0, nil })))
			}

			for range tc.cycles {
				if tc.disableRedirects {
					require.NoError(t, s.DisableRedirects())
				}
				for i := 0; i < tc.parallelReqs; i++ {
					for _, net := range tc.networks {
						wg.Go(func() {
							host := "127.0.0.1"
							if net == activator.NetworkTCP6ONLY || net == activator.NetworkTCPAny {
								host = "[::1]"
							}

							req, err := http.NewRequest(http.MethodGet, fmt.Sprintf("http://%s:%d", host, port), nil)
							if !assert.NoError(t, err) {
								return
							}
							resp, err := c.Do(req)
							if !assert.NoError(t, err) {
								return
							}

							b, err := io.ReadAll(resp.Body)
							if !assert.NoError(t, err) {
								return
							}

							assert.Equal(t, tc.expectedCode, resp.StatusCode)
							assert.Equal(t, tc.expectedBody, string(b))
							t.Log(string(b))
						})
					}
				}
				wg.Wait()
				assert.NoError(t, s.Reset())
				for _, ln := range s.listeners {
					if err := ln.reuse.Listeners.Delete(uint32(appKey)); err != nil {
						if !errors.Is(err, ebpf.ErrKeyNotExist) {
							assert.NoError(t, err)
						}
					}
				}
			}
			var key uint32
			var val uint64
			count := 0
			iter := s.trackerObjs.SocketTracker.Iterate()
			for iter.Next(&key, &val) {
				t.Logf("found %d: %d", key, val)
				count++
			}
			assert.Equal(t, 1, count, "one element in socket tracker map")
			last, err := s.LastActivity(uint16(port))
			if tc.expectLastActivity {
				assert.NoError(t, err)
				assert.Less(t, time.Since(last), time.Second)
			} else {
				assert.Error(t, err)
				assert.ErrorIs(t, err, activator.NoActivityRecordedErr{})
			}
			cancel()
			s.Stop(ctx)
			assert.NoError(t, cmd.Process.Kill())
			_ = cmd.Wait()
		})
	}
}

// TestReuseActivatorMigrateProbe ensures that a kubelet connection pending in
// the accept queue of a dual-stack app listener gets migrated to the probe
// listener and not the wake listener when the app goes away.
func TestReuseActivatorMigrateProbe(t *testing.T) {
	require.NoError(t, activator.MountBPFFS(activator.BPFFSPath))
	nn, err := ns.GetCurrentNS()
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	port, err := activator.FreePort()
	require.NoError(t, err)
	s, err := New(ctx, nn, "/sys/fs/cgroup", trackerInterface("lo"))
	require.NoError(t, err)
	defer s.Stop(ctx)

	cmd, err := runApp(t, port, activator.NetworkTCPAny)
	require.NoError(t, err)

	woken := make(chan struct{}, 1)
	require.NoError(t, s.Reload(
		ProbeAddr(new(netip.MustParseAddr("127.0.0.1"))),
		RestoreHook(func() (int, error) {
			woken <- struct{}{}
			return 0, errors.New("unexpected wake")
		}),
	))
	listeners := activator.Listeners{{Port: uint16(port), Network: activator.NetworkTCPAny}}
	require.NoError(t, s.Start(ctx, cmd.Process.Pid, listeners, false))
	require.NoError(t, s.Reset())

	require.NoError(t, cmd.Process.Signal(syscall.SIGSTOP))
	var ws syscall.WaitStatus
	_, err = syscall.Wait4(cmd.Process.Pid, &ws, syscall.WUNTRACED, nil)
	require.NoError(t, err)
	require.True(t, ws.Stopped())
	conn, err := net.DialTimeout("tcp4", fmt.Sprintf("127.0.0.1:%d", port), time.Second)
	require.NoError(t, err)
	//nolint:errcheck
	defer conn.Close()
	_, err = conn.Write([]byte("GET / HTTP/1.1\r\nHost: localhost\r\n\r\n"))
	require.NoError(t, err)

	require.NoError(t, cmd.Process.Kill())
	_ = cmd.Wait()

	require.NoError(t, conn.SetDeadline(time.Now().Add(time.Second*2)))
	b, err := io.ReadAll(conn)
	require.NoError(t, err)
	assert.Contains(t, string(b), "ok\n")
	select {
	case <-woken:
		t.Error("probe connection migrated to wake listener")
	default:
	}
}

func runApp(t *testing.T, port int, networks ...activator.Network) (*exec.Cmd, error) {
	cmd := exec.Command(os.Args[0], "-test.run=^TestReuseActivator$")

	nets := []string{}
	for _, net := range networks {
		nets = append(nets, string(net))
	}
	cmd.Env = append(
		os.Environ(),
		"IN_NET_PID_NS=1",
		fmt.Sprintf("NETWORKS=%s", strings.Join(nets, ",")),
		fmt.Sprintf("ADDRESS=:%d", port),
		fmt.Sprintf("PORT=%d", port),
		fmt.Sprintf("RESPONSE=%s", "app"),
		"GODEBUG=multipathtcp=0",
	)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cgroup := appCgroup(t)
	//nolint:errcheck
	defer cgroup.Close()
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags:  syscall.CLONE_NEWPID,
		UseCgroupFD: true,
		CgroupFD:    int(cgroup.Fd()),
	}
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("failed to create pipe: %v", err)
	}
	//nolint:errcheck
	defer r.Close()
	cmd.ExtraFiles = []*os.File{w}

	require.NoError(t, cmd.Start())
	assert.NoError(t, w.Close())
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	ready := make(chan struct{})
	go func() {
		buf := make([]byte, 1)
		_, err := r.Read(buf)
		assert.NoError(t, err)
		close(ready)
	}()
	<-ready
	t.Logf("using pid %d", cmd.Process.Pid)
	return cmd, nil
}

// appCgroup creates a cgroup below the test's own one, so the app gets its
// own cgroup like a container and the activator doesn't find the test's
// sockets when looking up the app's listeners.
func appCgroup(t *testing.T) *os.File {
	group, err := cgroup2.PidGroupPath(os.Getpid())
	require.NoError(t, err)
	dir, err := os.MkdirTemp(filepath.Join("/sys/fs/cgroup", group), "app-")
	require.NoError(t, err)
	// registered before the app's cleanup, so it runs after the app is gone
	t.Cleanup(func() { _ = os.Remove(dir) })
	f, err := os.Open(dir)
	require.NoError(t, err)
	return f
}

func listenAndServe(t *testing.T) {
	wg := sync.WaitGroup{}
	listeners := []net.Listener{}
	for n := range strings.SplitSeq(os.Getenv("NETWORKS"), ",") {
		fmt.Printf("listening on %s\n", n)
		ln, err := net.Listen(n, os.Getenv("ADDRESS"))
		if err != nil {
			t.Fatalf("create listener in isolated netns: %v", err)
		}
		//nolint:errcheck
		defer ln.Close()
		listeners = append(listeners, ln)
	}
	pipe := os.NewFile(3, "pipe")
	_, err := pipe.Write([]byte{1})
	assert.NoError(t, err)
	assert.NoError(t, pipe.Close())

	for _, ln := range listeners {
		wg.Go(func() {
			assert.NoError(t, http.Serve(ln, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, err := fmt.Fprint(w, os.Getenv("RESPONSE"))
				assert.NoError(t, err)
			})))
		})
	}
	fmt.Println("serving")
	wg.Wait()
	fmt.Println("wait done")
}

func checkFDLeaks(t *testing.T) func() {
	t.Helper()
	before := getFDs(t)

	return func() {
		t.Helper()
		// this looks silly but gets rid of *some* flakiness with fd tracking
		runtime.GC()
		runtime.GC()

		after := getFDs(t)
		if len(after) > len(before) {
			b, err := json.MarshalIndent(diff(before, after), "", "  ")
			assert.NoError(t, err)
			t.Errorf("file descriptor leak detected! Before: %d, After: %d\nLeaked FDs: %s",
				len(before), len(after), b)
		}
	}
}

func getFDs(t *testing.T) map[string]string {
	t.Helper()

	fdDir := "/proc/self/fd"
	entries, err := os.ReadDir(fdDir)
	if err != nil {
		t.Fatalf("failed to read open FDs: %v", err)
	}

	fds := make(map[string]string, len(entries))
	for _, entry := range entries {
		target, err := os.Readlink(fdDir + "/" + entry.Name())
		if err != nil {
			target = "unknown"
		}
		fds[entry.Name()] = target
	}
	return fds
}

func diff(before, after map[string]string) map[string]string {
	leaked := make(map[string]string)
	for fd, target := range after {
		if _, ok := before[fd]; !ok {
			leaked[fd] = target
		}
	}
	return leaked
}
