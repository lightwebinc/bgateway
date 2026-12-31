// Package version says what a command was built from.
package version

import (
	"fmt"
	"runtime"
	"runtime/debug"
)

// Version and Commit are set when a release is built
// (-ldflags "-X .../internal/version.Version=1.2.3 -X .../internal/version.Commit=<sha>").
// A build from source leaves them as they are: it prints "dev" and, when
// the toolchain recorded one, the revision of the checkout it was built in.
var (
	Version = "dev"
	Commit  = ""
)

// String is one line for a command's -version: its name, its version, the
// commit it was built from and the Go toolchain that built it.
func String(name string) string {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		bi = nil
	}
	return line(name, Version, Commit, bi)
}

func line(name, version, commit string, bi *debug.BuildInfo) string {
	if commit == "" && bi != nil {
		dirty := false
		for _, s := range bi.Settings {
			switch s.Key {
			case "vcs.revision":
				commit = s.Value
			case "vcs.modified":
				dirty = s.Value == "true"
			}
		}
		if commit != "" && dirty {
			commit += "-dirty"
		}
	}
	if commit == "" {
		commit = "unknown"
	}
	return fmt.Sprintf("%s %s (commit %s, %s)", name, version, commit, runtime.Version())
}
