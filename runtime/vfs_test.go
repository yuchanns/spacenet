package runtime_test

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yuchanns/spacenet/runtime"
)

type permDeniedFS struct{}

type permDeniedInfo struct{}

func (permDeniedInfo) Name() string       { return "secret.pem" }
func (permDeniedInfo) Size() int64        { return 10 }
func (permDeniedInfo) Mode() fs.FileMode  { return 0o600 }
func (permDeniedInfo) ModTime() time.Time { return time.Time{} }
func (permDeniedInfo) IsDir() bool        { return false }
func (permDeniedInfo) Sys() any           { return nil }

func (permDeniedFS) Open(name string) (fs.File, error) {
	if name == "secret.pem" {
		return nil, fs.ErrPermission
	}
	return nil, fs.ErrNotExist
}

func (permDeniedFS) Stat(name string) (fs.FileInfo, error) {
	if name == "secret.pem" {
		return permDeniedInfo{}, nil
	}
	return nil, fs.ErrNotExist
}

func TestLayeredFSReadFilePreservesPermissionError(t *testing.T) {
	vfs := runtime.NewLayeredFS("", true, permDeniedFS{})
	_, _, err := vfs.ReadFile("secret.pem")
	if err == nil {
		t.Fatal("expected error reading permission-denied file")
	}
	if !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("expected fs.ErrPermission, got: %v", err)
	}
	if strings.Contains(err.Error(), "No such file or directory") {
		t.Fatalf("permission error must not be masked as ENOENT: %v", err)
	}
}

func TestLayeredFSReadFileStatPermissionNoFallback(t *testing.T) {
	if goruntime.GOOS == "windows" {
		t.Skip("POSIX directory traverse permissions differ on Windows")
	}
	if os.Geteuid() == 0 {
		t.Skip("root bypasses chmod 0000 traverse restrictions")
	}

	dir := t.TempDir()
	for _, layer := range []string{"top", "base"} {
		if err := os.MkdirAll(filepath.Join(dir, layer, "config"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, layer, "config", "site.txt"), []byte(layer), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "base", "fallback.txt"), []byte("from-base"), 0o600); err != nil {
		t.Fatal(err)
	}

	topDir := filepath.Join(dir, "top")
	lockedDir := filepath.Join(topDir, "config")
	if err := os.Chmod(lockedDir, 0o000); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chmod(lockedDir, 0o700) }()

	// Verify OS actually rejects Stat with ErrPermission under current user.
	if _, statErr := os.Stat(filepath.Join(topDir, "config", "site.txt")); !errors.Is(statErr, fs.ErrPermission) {
		t.Skipf("environment does not enforce chmod 0000 on Stat: %v", statErr)
	}

	baseFS := os.DirFS(filepath.Join(dir, "base"))
	cases := []struct {
		name string
		vfs  *runtime.LayeredFS
	}{
		{"os-only", runtime.NewLayeredFS(topDir, false)},
		{"os-over-dirfs", runtime.NewLayeredFS(topDir, false, baseFS)},
		{"dirfs-over-dirfs", runtime.NewLayeredFS("", true, os.DirFS(topDir), baseFS)},
		{"dirfs-over-mapfs", runtime.NewLayeredFS("", true, os.DirFS(topDir), fstest.MapFS{
			"config/site.txt": &fstest.MapFile{Data: []byte("mapfs")},
			"fallback.txt":    &fstest.MapFile{Data: []byte("from-base")},
		})},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data, _, err := tc.vfs.ReadFile("config/site.txt")
			if !errors.Is(err, fs.ErrPermission) {
				t.Fatalf("expected fs.ErrPermission without fallback, got data=%q err=%v", string(data), err)
			}
			if tc.name != "os-only" {
				// Genuine missing file in upper layer MUST still fall back to lower layer.
				fb, _, fberr := tc.vfs.ReadFile("fallback.txt")
				if fberr != nil || string(fb) != "from-base" {
					t.Fatalf("missing file fallback failed: data=%q err=%v", string(fb), fberr)
				}
			}
		})
	}
}

func TestSendLuaReturnsErrMessageTooLarge(t *testing.T) {
	node, err := runtime.NewNode(runtime.Config{
		Threads:   1,
		LogOutput: io.Discard,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()

	huge := strings.Repeat("a", runtime.MaxMessageSize+1024)
	err = node.SendLua(":00000001", huge)
	if !errors.Is(err, runtime.ErrMessageTooLarge) {
		t.Fatalf("expected runtime.ErrMessageTooLarge, got: %v", err)
	}
}
