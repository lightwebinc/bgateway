package main

import (
	"context"
	"strings"
	"testing"

	cbca "github.com/lightwebinc/bcommon/bca"
	"github.com/lightwebinc/bcommon/headerwork"
)

// TestLoadCertsNeedsSpends: certificates are never taken without a view of
// spends to check their registrations against.
func TestLoadCertsNeedsSpends(t *testing.T) {
	_, err := loadCerts(context.Background(), []string{"unused"}, cbca.Lab(cbca.FromStore(headerwork.NewStore()), 1))
	if err == nil || !strings.Contains(err.Error(), "no view of spends") {
		t.Fatalf("no spends: %v", err)
	}
}
