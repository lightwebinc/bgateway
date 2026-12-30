package docscheck

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"
)

// pin is one module whose version the documents name: each naming must
// equal go.mod's require, so a bump that leaves the documents behind fails
// here. Every document listed must name the version at least once.
type pin struct {
	named     *regexp.Regexp
	documents []string
}

var both = []string{"README.md", "docs/architecture.md"}

var pinned = map[string]pin{
	"github.com/lightwebinc/bcommon":      {regexp.MustCompile(`bcommon(?:\]\([^)]*\))? (v\d+\.\d+\.\d+)`), both},
	"github.com/bsv-blockchain/go-sdk":    {regexp.MustCompile(`go-sdk is pinned at (?:exactly )?(v\d+\.\d+\.\d+)`), both},
	"github.com/lightwebinc/bvpc":         {regexp.MustCompile(`bvpc(?:\]\([^)]*\))? (v\d+\.\d+\.\d+)`), []string{"README.md"}},
	"github.com/lightwebinc/borg":         {regexp.MustCompile(`borg(?:\]\([^)]*\))? (v\d+\.\d+\.\d+)`), []string{"README.md"}},
	"github.com/lightwebinc/shard-common": {regexp.MustCompile(`shard-common(?:\]\([^)]*\))? (v\d+\.\d+\.\d+)`), []string{"README.md"}},
}

func TestDocumentedPinsMatchGoMod(t *testing.T) {
	mod, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	for path, p := range pinned {
		req := regexp.MustCompile(`(?m)^\s*` + regexp.QuoteMeta(path) + ` (v\S+)`).FindSubmatch(mod)
		if req == nil {
			t.Fatalf("go.mod does not require %s", path)
		}
		want := string(req[1])
		for _, d := range p.documents {
			b, err := os.ReadFile(filepath.Join(root, d))
			if err != nil {
				t.Fatal(err)
			}
			ms := p.named.FindAllSubmatch(b, -1)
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
