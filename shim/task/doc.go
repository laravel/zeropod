// Package task implements the zeropod task service by wrapping the runc task
// service of containerd.
//
// The following files are copies of upstream containerd at the version in
// go.mod and should be synced on every containerd bump:
//
//   - service.go: cmd/containerd-shim-runc-v2/task/service.go, only the oom
//     import differs.
//   - oom/: internal/oom, unchanged.
//   - plugin/plugin_linux.go: cmd/containerd-shim-runc-v2/task/plugin/plugin_linux.go,
//     registers NewZeropodService instead of NewTaskService.
package task
