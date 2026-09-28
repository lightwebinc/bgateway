//go:build unix

package flowdesc_test

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lightwebinc/bgateway/internal/flowdesc"
)

// within runs f and fails the test if it has not returned within d (a FIFO
// opened for reading would block until a writer appears).
func within(t *testing.T, d time.Duration, name string, f func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- f() }()
	select {
	case err := <-done:
		return err
	case <-time.After(d):
		t.Fatalf("%s: still blocked after %v", name, d)
		return nil
	}
}

// TestLoadRefusesFIFO: a FIFO given as -flows, or as a file in a
// descriptor directory, is refused (or skipped) without being opened.
func TestLoadRefusesFIFO(t *testing.T) {
	dir := t.TempDir()
	fifo := filepath.Join(dir, "flows.json")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Skipf("mkfifo: %v", err)
	}
	// Unblock any open left behind if a check regresses, so the test ends.
	t.Cleanup(func() {
		if w, err := os.OpenFile(fifo, os.O_WRONLY|syscall.O_NONBLOCK, 0); err == nil {
			w.Close()
		}
	})
	if err := within(t, 2*time.Second, "Load(fifo)", func() error { _, err := flowdesc.Load(fifo); return err }); !errors.Is(err, flowdesc.ErrDescriptor) {
		t.Fatalf("Load(fifo): %v", err)
	}
	if err := within(t, 2*time.Second, "LoadFile(fifo)", func() error { _, err := flowdesc.LoadFile(fifo); return err }); !errors.Is(err, flowdesc.ErrDescriptor) {
		t.Fatalf("LoadFile(fifo): %v", err)
	}
	// In a directory the FIFO is skipped; with nothing else there is nothing
	// to serve.
	if err := within(t, 2*time.Second, "Load(dir)", func() error { _, err := flowdesc.Load(dir); return err }); !errors.Is(err, flowdesc.ErrDescriptor) {
		t.Fatalf("Load(dir with fifo): %v", err)
	}
}

// TestLoadBoundsDirectoryEntries: a directory of more than MaxDirEntries
// entries is refused, even when none of them is a descriptor.
func TestLoadBoundsDirectoryEntries(t *testing.T) {
	if testing.Short() {
		t.Skip("creates MaxDirEntries files")
	}
	dir := t.TempDir()
	for i := 0; i <= flowdesc.MaxDirEntries; i++ {
		f, err := os.Create(filepath.Join(dir, strconv.Itoa(i)+".txt"))
		if err != nil {
			t.Fatal(err)
		}
		f.Close()
	}
	_, err := flowdesc.Load(dir)
	if !errors.Is(err, flowdesc.ErrDescriptor) || !strings.Contains(err.Error(), "entries") {
		t.Fatalf("oversized directory: %v", err)
	}
}
