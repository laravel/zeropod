# Development

For iterating on shim development it's recommended to use
[kind](https://kind.sigs.k8s.io). Once installed and a cluster has been
created (`kind create cluster --config=e2e/kind.yaml`) run `make install-kind`
to build and install everything on the kind cluster. After making code changes
the fastest way to update the shim is using `make build-kind`, since this will
only build the binary and copy the updated binary to the cluster.

## Developing on an M1+ Mac

It can be a bit hard to get this running on an arm Mac. First off, the shim
itself does not run on MacOS at all as it requires linux. But we can run it
inside a kind cluster using a podman machine. One important thing to note is
that the podman machine needs to run rootful, else checkpointing (CRIU) does
not seem to work. Also so far I have not been able to get this running with
Docker desktop.

Dependencies:

* [podman](https://podman.io/docs/installation#macos)
* [kind](https://kind.sigs.k8s.io/docs/user/quick-start#installing-with-a-package-manager)

```bash
podman machine init --rootful
podman machine start
kind create cluster --config=e2e/kind.yaml
make install-kind
```

Now your kind cluster should have a working zeropod installation. The e2e
tests can also be run but it's a bit more involved than just running `go test`
since that requires `GOOS=linux`. You can use `make docker-test-e2e` to run
the e2e tests within a docker container, so everything will be run on the
linux podman VM.

## Bumping containerd

Some files in `shim/task` are copies of upstream containerd, see
[shim/task/doc.go](../shim/task/doc.go). After bumping containerd in `go.mod`,
compare them against the new version and carry over any upstream changes:

```bash
U=$(go list -m -f '{{.Dir}}' github.com/containerd/containerd/v2)
diff $U/cmd/containerd-shim-runc-v2/task/service.go shim/task/service.go
diff $U/cmd/containerd-shim-runc-v2/task/plugin/plugin_linux.go shim/task/plugin/plugin_linux.go
diff -r $U/internal/oom shim/task/oom
```

Only the differences listed in `doc.go` should remain.
