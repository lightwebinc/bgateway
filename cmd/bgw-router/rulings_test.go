package main

import (
	"bytes"
	"io"
	"strings"
	"testing"
	"time"
)

// TestRulingG1TreeWaitFlag: -park-max-age defaults to 2 s, and the router
// built from the default flags waits that long.
func TestRulingG1TreeWaitFlag(t *testing.T) {
	c, err := parseArgs(nil, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if c.parkMaxAge != 2*time.Second {
		t.Fatalf("-park-max-age default %v", c.parkMaxAge)
	}
	p := newPub(t)
	c.policy, c.headers = p.policyFile(t), p.headersFile(t)
	r, err := build(c, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer r.out.Close()
	if got := r.v.ParkOptions().MaxAge; got != 2*time.Second {
		t.Fatalf("park age %v", got)
	}
	var help bytes.Buffer
	_, _ = parseArgs([]string{"-h"}, &help)
	if !strings.Contains(help.String(), "(default 2s)") {
		t.Fatalf("-h does not show the 2s default:\n%s", help.String())
	}
}
