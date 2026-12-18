package image

import (
	"archive/tar"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	imagev1 "github.com/laravel/zeropod/api/image/v1"
	"github.com/laravel/zeropod/manager/nodekey"
	"github.com/mholt/archives"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

// Client pulls images from the image services of other nodes.
type Client struct {
	tlsConfig *tls.Config
}

func NewClient(tlsConfig *tls.Config) *Client {
	return &Client{tlsConfig: tlsConfig}
}

type PullStats struct {
	Duration         time.Duration
	TransferredBytes int
}

// Pull pulls the image with imageID from the image service at addr and
// extracts it into dst. The image service has to present a certificate with a
// key matching peerPin.
func (c *Client) Pull(ctx context.Context, addr, peerPin, imageID, dst string) (PullStats, error) {
	stats := PullStats{}
	beforePull := time.Now()
	tlsConfig := nodekey.VerifyPeer(c.tlsConfig, peerPin)
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)))
	if err != nil {
		return stats, fmt.Errorf("creating image service client: %w", err)
	}
	//nolint:errcheck
	defer conn.Close()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	cl, err := imagev1.NewImageServiceClient(conn).PullImage(ctx, &imagev1.PullImageRequest{ImageId: imageID})
	if err != nil {
		return stats, err
	}

	var extractErr error
	extractDone := make(chan struct{})
	r, w := io.Pipe()
	defer func() {
		_ = w.Close()
		<-extractDone
	}()
	go func() {
		defer close(extractDone)
		extractErr = extract(ctx, dst, r)
		// unblocks pending writes if extract stopped reading early
		r.CloseWithError(extractErr)
	}()
	for {
		img, err := cl.Recv()
		if err != nil {
			if err == io.EOF {
				_ = w.Close()
				break
			}
			return stats, err
		}
		n, err := w.Write(img.ImageData)
		if err != nil {
			return stats, fmt.Errorf("sending image data: %w", err)
		}
		stats.TransferredBytes += n
		select {
		case <-ctx.Done():
			return stats, ctx.Err()
		default:
		}
	}
	<-extractDone
	if extractErr != nil {
		return stats, extractErr
	}
	stats.Duration = time.Since(beforePull)
	return stats, nil
}

func extract(ctx context.Context, dst string, reader io.ReadCloser) error {
	format := archives.CompressedArchive{
		Compression: archives.Zstd{},
		Extraction:  archives.Tar{},
	}

	if err := os.MkdirAll(dst, os.ModePerm); err != nil {
		return err
	}
	root, err := os.OpenRoot(dst)
	if err != nil {
		return err
	}
	//nolint:errcheck
	defer root.Close()

	return format.Extract(ctx, reader, func(ctx context.Context, f archives.FileInfo) error {
		header, ok := f.Sys().(*tar.Header)
		if !ok {
			return fmt.Errorf("%s: missing tar header", f.NameInArchive)
		}
		name := filepath.Clean(f.NameInArchive)
		if err := createEntry(root, name, header, f); err != nil {
			return err
		}
		// chmod would follow the link and links have no mode of their own
		if header.Typeflag != tar.TypeSymlink {
			if err := root.Chmod(name, f.Mode()); err != nil {
				return err
			}
		}
		return root.Lchown(name, header.Uid, header.Gid)
	})
}

// createEntry creates name with the type of the tar entry. The container
// upper dir contains FIFOs, symlinks and overlay whiteouts (0:0 char devices),
// which all have to keep their type for the restore and the overlay mount.
func createEntry(root *os.Root, name string, header *tar.Header, f archives.FileInfo) error {
	switch header.Typeflag {
	case tar.TypeDir:
		return root.MkdirAll(name, f.Mode().Perm())
	case tar.TypeReg:
		return writeFile(root, name, f)
	case tar.TypeSymlink:
		return root.Symlink(header.Linkname, name)
	case tar.TypeFifo, tar.TypeChar, tar.TypeBlock:
		return mknod(root, name, header)
	default:
		return fmt.Errorf("%s: unsupported tar entry type %q", name, header.Typeflag)
	}
}

func writeFile(root *os.Root, name string, f archives.FileInfo) error {
	rc, err := f.Open()
	if err != nil {
		return err
	}
	//nolint:errcheck
	defer rc.Close()

	file, err := root.OpenFile(name, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, f.Mode().Perm())
	if err != nil {
		return err
	}
	if _, err := io.Copy(file, rc); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}

func mknod(root *os.Root, name string, header *tar.Header) error {
	// os.Root has no mknod, so create it relative to the parent opened
	// through the root.
	dir, err := root.Open(filepath.Dir(name))
	if err != nil {
		return err
	}
	//nolint:errcheck
	defer dir.Close()

	mode := uint32(header.Mode & 0o7777)
	switch header.Typeflag {
	case tar.TypeFifo:
		mode |= unix.S_IFIFO
	case tar.TypeChar:
		mode |= unix.S_IFCHR
	case tar.TypeBlock:
		mode |= unix.S_IFBLK
	}
	dev := unix.Mkdev(uint32(header.Devmajor), uint32(header.Devminor))
	if err := unix.Mknodat(int(dir.Fd()), filepath.Base(name), mode, int(dev)); err != nil {
		return fmt.Errorf("mknod %s: %w", name, err)
	}
	return nil
}
