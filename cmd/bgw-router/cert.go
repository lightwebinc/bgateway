package main

import (
	"context"
	"fmt"
	"io"
	"net/netip"
	"os"
	"sync/atomic"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	cbca "github.com/lightwebinc/bcommon/bca"
)

// Certified sources (-cert). A sheet carries no registration, so a
// publisher's certified addresses reach the
// router as certificates (bgw-pub chain cert -out), one file each. Every
// certificate is checked once, at start, under the registrant's own key
// (bcommon bca.Verify); the policy's certified inner_src rule then asks
// whether a batch's publisher certified a packet's source.

// maxCertFile bounds one certificate file; maxCertFiles bounds -cert.
const (
	maxCertFile  = 16 << 10
	maxCertFiles = 4096
)

type certKey struct {
	publisher [33]byte
	addr      netip.Addr
}

// certSet is the policy's CertChecker. It is read only once
// built, and safe for concurrent use.
type certSet struct {
	held               map[certKey]struct{}
	certified, refused atomic.Uint64
}

// loadCerts reads and checks the certificates. A certificate that does not
// verify is an error: the operator gave a file that certifies nothing.
func loadCerts(ctx context.Context, files []string, params cbca.Params) (*certSet, error) {
	if len(files) > maxCertFiles {
		return nil, fmt.Errorf("-cert: %d files, at most %d", len(files), maxCertFiles)
	}
	cs := &certSet{held: map[certKey]struct{}{}}
	for _, f := range files {
		b, err := readCert(f)
		if err != nil {
			return nil, err
		}
		c, err := cbca.ParseCert(b, maxCertFile)
		if err != nil {
			return nil, fmt.Errorf("-cert %s: %w", f, err)
		}
		addr, err := cbca.Generate(c)
		if err != nil {
			return nil, fmt.Errorf("-cert %s: %w", f, err)
		}
		key, err := ec.ParsePubKey(c.PublicKey[:])
		if err != nil {
			return nil, fmt.Errorf("-cert %s: %w", f, err)
		}
		if err := cbca.Verify(ctx, addr, key, c, params); err != nil {
			return nil, fmt.Errorf("-cert %s (%s): %w", f, addr, err)
		}
		cs.held[certKey{c.PublicKey, addr}] = struct{}{}
	}
	return cs, nil
}

// readCert reads one certificate file, bounded whatever the path is.
func readCert(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("-cert: %w", err)
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, maxCertFile+1))
	if err != nil {
		return nil, fmt.Errorf("-cert %s: %w", path, err)
	}
	if len(b) > maxCertFile {
		return nil, fmt.Errorf("-cert %s: more than %d bytes", path, maxCertFile)
	}
	return b, nil
}

// Certified answers the policy: did publisher certify src?
func (c *certSet) Certified(publisher [33]byte, src netip.Addr) bool {
	if _, ok := c.held[certKey{publisher, src}]; ok {
		c.certified.Add(1)
		return true
	}
	c.refused.Add(1)
	return false
}

func (c *certSet) writeMetrics(w io.Writer) {
	p := printer(w)
	p("# HELP bgw_router_certificates Certified addresses held, each checked at start.\n# TYPE bgw_router_certificates gauge\nbgw_router_certificates %d\n", len(c.held))
	p("# HELP bgw_router_certified_total Packets whose source their publisher certified.\n# TYPE bgw_router_certified_total counter\nbgw_router_certified_total %d\n", c.certified.Load())
	p("# HELP bgw_router_not_certified_total Packets under a certified rule whose source their publisher did not certify.\n# TYPE bgw_router_not_certified_total counter\nbgw_router_not_certified_total %d\n", c.refused.Load())
}
