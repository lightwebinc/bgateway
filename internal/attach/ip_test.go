package attach

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// ip is looked for in the fixed directories, in order, and never by the
// PATH of the environment: a file that cannot be run, a directory of the
// name and a directory that is not there are passed over.
func TestFindIP(t *testing.T) {
	root := t.TempDir()
	dirs := []string{filepath.Join(root, "none"), filepath.Join(root, "a"), filepath.Join(root, "b"), filepath.Join(root, "c")}
	for _, d := range dirs[1:] {
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := findIP(dirs); err == nil {
		t.Fatal("found ip where there is none")
	}
	if err := os.WriteFile(filepath.Join(dirs[1], "ip"), []byte("#!/bin/sh\n"), 0o600); err != nil { // not executable
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dirs[2], "ip"), 0o700); err != nil { // a directory
		t.Fatal(err)
	}
	if _, err := findIP(dirs); err == nil {
		t.Fatal("took a file that cannot be run, or a directory")
	}
	want := filepath.Join(dirs[3], "ip")
	if err := os.WriteFile(want, []byte("#!/bin/sh\necho here\n"), 0o700); err != nil { //nolint:gosec // a test's own script
		t.Fatal(err)
	}
	if got, err := findIP(dirs); err != nil || got != want {
		t.Fatalf("%q, %v", got, err)
	}

	// Run uses the fixed directories, whatever PATH says.
	was := ipDirs
	ipDirs = dirs
	t.Cleanup(func() { ipDirs = was })
	t.Setenv("PATH", dirs[1])
	out, err := IP{}.Run(context.Background())
	if err != nil || strings.TrimSpace(string(out)) != "here" {
		t.Fatalf("%q, %v", out, err)
	}
	ipDirs = dirs[:3]
	if _, err := (IP{}).Run(context.Background()); err == nil {
		t.Fatal("ran an ip that is in none of the directories")
	}
	// A path that is set is used as it is.
	if out, err := (IP{Path: want}).Run(context.Background()); err != nil || strings.TrimSpace(string(out)) != "here" {
		t.Fatalf("%q, %v", out, err)
	}
}
