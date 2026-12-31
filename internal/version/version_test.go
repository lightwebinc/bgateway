package version

import (
	"runtime"
	"runtime/debug"
	"testing"
)

func TestLine(t *testing.T) {
	vcs := &debug.BuildInfo{Settings: []debug.BuildSetting{{Key: "vcs.revision", Value: "abc123"}, {Key: "vcs.modified", Value: "true"}}}
	for _, c := range []struct {
		version, commit string
		bi              *debug.BuildInfo
		want            string
	}{
		{"1.2.3", "def456", vcs, "bgw-x 1.2.3 (commit def456, " + runtime.Version() + ")"},
		{"dev", "", vcs, "bgw-x dev (commit abc123-dirty, " + runtime.Version() + ")"},
		{"dev", "", &debug.BuildInfo{}, "bgw-x dev (commit unknown, " + runtime.Version() + ")"},
		{"dev", "", nil, "bgw-x dev (commit unknown, " + runtime.Version() + ")"},
	} {
		if got := line("bgw-x", c.version, c.commit, c.bi); got != c.want {
			t.Errorf("%q, want %q", got, c.want)
		}
	}
	if String("bgw-x") == "" {
		t.Error("empty")
	}
}
