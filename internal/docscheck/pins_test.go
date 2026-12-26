package docscheck

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"
)

// pinned are the modules whose versions README.md and docs/architecture.md
// name: each naming must equal go.mod's require, so a bump that leaves the
// documents behind fails here.
var pinned = map[string]*regexp.Regexp{
	"github.com/lightwebinc/bcommon":   regexp.MustCompile(`bcommon(?:\]\([^)]*\))? (v\d+\.\d+\.\d+)`),
	"github.com/bsv-blockchain/go-sdk": regexp.MustCompile(`go-sdk is pinned at (?:exactly )?(v\d+\.\d+\.\d+)`),
}

var pinDocuments = []string{"README.md", "docs/architecture.md"}

func TestDocumentedPinsMatchGoMod(t *testing.T) {
	mod, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	for path, named := range pinned {
		req := regexp.MustCompile(`(?m)^\s*` + regexp.QuoteMeta(path) + ` (v\S+)`).FindSubmatch(mod)
		if req == nil {
			t.Fatalf("go.mod does not require %s", path)
		}
		want := string(req[1])
		for _, d := range pinDocuments {
			b, err := os.ReadFile(filepath.Join(root, d))
			if err != nil {
				t.Fatal(err)
			}
			ms := named.FindAllSubmatch(b, -1)
			if len(ms) == 0 {
				t.Errorf("%s names no version of %s", d, path)
			}
			for _, m := range ms {
				if got := string(m[1]); got != want {
					t.Errorf("%s names %s %s; go.mod requires %s", d, path, got, want)
				}
			}
		}
	}
}
