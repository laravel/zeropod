package image_test

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	nodev1 "github.com/laravel/zeropod/api/node/v1"
	"github.com/laravel/zeropod/manager/image"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestPull(t *testing.T) {
	svc := startImageService(t)
	dst := t.TempDir()

	stats, err := image.NewClient(svc.clientTLS).Pull(context.Background(), svc.addr, svc.serverPin, testImageID, dst)
	require.NoError(t, err)
	assert.Greater(t, stats.TransferredBytes, testImageSize)
	assert.NotZero(t, stats.Duration)

	got, err := os.ReadFile(filepath.Join(dst, nodev1.SnapshotSuffix, "pages-1.img"))
	require.NoError(t, err)
	assert.Equal(t, svc.data, got)
}

func TestPullSpecialFiles(t *testing.T) {
	svc := startImageService(t)
	upper := nodev1.UpperPath(testImageID)
	require.NoError(t, os.MkdirAll(filepath.Join(upper, "run"), 0o755))
	require.NoError(t, unix.Mkfifo(filepath.Join(upper, "run/app.out"), 0o600))
	require.NoError(t, os.Chmod(filepath.Join(upper, "run/app.out"), 0o640))
	require.NoError(t, os.Symlink("/etc/passwd", filepath.Join(upper, "passwd")))
	whiteout := true
	if err := unix.Mknod(filepath.Join(upper, "deleted"), unix.S_IFCHR|0o600, 0); err != nil {
		require.ErrorIs(t, err, unix.EPERM)
		t.Log("no CAP_MKNOD, skipping whiteout")
		whiteout = false
	}

	dst := t.TempDir()
	_, err := image.NewClient(svc.clientTLS).Pull(context.Background(), svc.addr, svc.serverPin, testImageID, dst)
	require.NoError(t, err)
	gotUpper := filepath.Join(dst, nodev1.SnapshotSuffix, nodev1.UpperSuffix)

	fi, err := os.Lstat(filepath.Join(gotUpper, "run/app.out"))
	require.NoError(t, err)
	assert.Equal(t, os.ModeNamedPipe, fi.Mode().Type())
	assert.Equal(t, os.FileMode(0o640), fi.Mode().Perm())

	target, err := os.Readlink(filepath.Join(gotUpper, "passwd"))
	require.NoError(t, err)
	assert.Equal(t, "/etc/passwd", target)

	if whiteout {
		fi, err := os.Lstat(filepath.Join(gotUpper, "deleted"))
		require.NoError(t, err)
		assert.Equal(t, os.ModeDevice|os.ModeCharDevice, fi.Mode().Type())
		assert.Zero(t, fi.Sys().(*syscall.Stat_t).Rdev)
	}
}
