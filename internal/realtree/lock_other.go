//go:build !unix

package realtree

// lockDir is a no-op where flock is not available: one process at a time
// must use a home by convention.
func lockDir(string) (func(), error) { return func() {}, nil }
