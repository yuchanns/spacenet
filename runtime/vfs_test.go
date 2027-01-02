package runtime_test

import (
	"errors"
	"io"
	"io/fs"
	"strings"
	"testing"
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
