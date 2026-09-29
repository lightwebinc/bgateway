package docscheck

import (
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// documents are the files that cite recorded output, relative to the
// repository root.
var documents = []string{
	"README.md", "docs/architecture.md", "docs/configuration.md", "docs/examples.md",
	"docs/measurements.md", "docs/r1.1-runbook.md", "internal/bca/README.md",
}

var cited = regexp.MustCompile("`(bench/[^`\\s]+)`")

const root = "../.."

// citedPaths returns every bench/ path the documents cite in backquotes,
// except bench/out/, the gitignored scratch directory bench/run.sh writes.
func citedPaths(t *testing.T) []string {
	t.Helper()
	seen := map[string]bool{}
	var out []string
	for _, d := range documents {
		b, err := os.ReadFile(filepath.Join(root, d))
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range cited.FindAllStringSubmatch(string(b), -1) {
			p := m[1]
			if strings.HasPrefix(p, "bench/out/") || p == "bench/out" || seen[p] {
				continue
			}
			seen[p] = true
			out = append(out, p)
		}
	}
	return out
}

// Every cited path exists (a glob matches at least one file).
func TestCitedEvidenceExists(t *testing.T) {
	paths := citedPaths(t)
	if len(paths) == 0 {
		t.Fatal("no bench/ citations found")
	}
	for _, p := range paths {
		ms, err := filepath.Glob(filepath.Join(root, p))
		if err != nil || len(ms) == 0 {
			t.Errorf("cited %s does not exist", p)
		}
	}
}

// Regression: bench/out/ held every cited file and was gitignored, so the
// first commit would have dropped the evidence and its drivers. No cited
// file may be ignored.
func TestCitedEvidenceNotIgnored(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not available")
	}
	if err := exec.Command("git", "-C", root, "rev-parse", "--git-dir").Run(); err != nil {
		t.Skip("not a git working tree")
	}
	var files []string
	for _, p := range citedPaths(t) {
		ms, _ := filepath.Glob(filepath.Join(root, p))
		for _, m := range ms {
			// A cited directory stands for every file under it.
			err := filepath.WalkDir(m, func(f string, d fs.DirEntry, err error) error {
				if err != nil || d.IsDir() {
					return err
				}
				rel, err := filepath.Rel(root, f)
				files = append(files, rel)
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	// check-ignore exits 0 when a path is ignored, 1 when none is.
	cmd := exec.Command("git", append([]string{"-C", root, "check-ignore", "--no-index", "-v", "--"}, files...)...)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("cited evidence is gitignored:\n%s", out)
	}
	if ee, ok := err.(*exec.ExitError); !ok || ee.ExitCode() != 1 {
		t.Fatalf("git check-ignore: %v\n%s", err, out)
	}
}
