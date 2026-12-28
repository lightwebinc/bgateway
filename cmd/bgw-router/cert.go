package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"sync/atomic"
	"time"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	cbca "github.com/lightwebinc/bcommon/bca"

	"github.com/lightwebinc/bgateway/internal/certspend"
)

// Certified sources (-cert). A sheet carries no registration, so a
// publisher's certified addresses reach the
// router as certificates (bgw-pub chain cert -out), one file each. Every
// certificate is checked once, at start, under the registrant's own key
// (bcommon bca.Verify); the policy's certified inner_src rule then asks
// whether a batch's publisher certified a packet's source. While the router
// runs each is checked again every recheck (certspend.DefaultRecheck),
// certspend.RecheckWorkers at a time, a whole pass within
// certspend.PassLimit. One that fails a pass (registration spent, block
// reorganized away, or no answer from the spend view, within the pass or
// not) stops counting at once and is counted, but is kept and checked
// again every pass: it counts again once a pass verifies it.

// maxCertFile bounds one certificate file; maxCertFiles bounds -cert.
const (
	maxCertFile  = 16 << 10
	maxCertFiles = 4096
)

type certKey struct {
	publisher [33]byte
	addr      netip.Addr
}

// certSet is the policy's CertChecker, safe for concurrent use.
type certSet struct {
	held                        *certspend.Held[certKey]
	params                      cbca.Params
	recheck                     time.Duration // 0 is certspend.DefaultRecheck
	certified, refused, dropped atomic.Uint64
}

// loadCerts reads and checks the certificates. A certificate that does not
// verify is an error: the operator gave a file that certifies nothing.
func loadCerts(ctx context.Context, files []string, params cbca.Params) (*certSet, error) {
	if len(files) > maxCertFiles {
		return nil, fmt.Errorf("-cert: %d files, at most %d", len(files), maxCertFiles)
	}
	if params.Spends == nil {
		return nil, errors.New("-cert: no view of spends: a certificate whose registration is spent certifies nothing")
	}
	cs := &certSet{held: certspend.NewKept[certKey](), params: params}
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
		cs.held.Add(certKey{c.PublicKey, addr}, certspend.Entry{Addr: addr, Key: key, Cert: c})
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

// run checks the certificates again on the recheck interval until ctx ends.
func (c *certSet) run(ctx context.Context) {
	every := c.recheck
	if every <= 0 {
		every = certspend.DefaultRecheck
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.dropped.Add(uint64(c.held.Recheck(ctx, c.params))) //nolint:gosec // a count
		}
	}
}

// Certified answers the policy: did publisher certify src?
func (c *certSet) Certified(publisher [33]byte, src netip.Addr) bool {
	if c.held.Has(certKey{publisher, src}) {
		c.certified.Add(1)
		return true
	}
	c.refused.Add(1)
	return false
}

func (c *certSet) writeMetrics(w io.Writer) {
	p := printer(w)
	p("# HELP bgw_router_certificates Certified addresses held, each checked at start and again while held.\n# TYPE bgw_router_certificates gauge\nbgw_router_certificates %d\n", c.held.Len())
	p("# HELP bgw_router_certificates_out Certificates kept but not counting: they failed their last check and are checked again every pass.\n# TYPE bgw_router_certificates_out gauge\nbgw_router_certificates_out %d\n", c.held.Out())
	p("# HELP bgw_router_certificates_dropped_total Certificates set aside by a later check (registration spent, block reorganized away, or no answer); each is checked again every pass.\n# TYPE bgw_router_certificates_dropped_total counter\nbgw_router_certificates_dropped_total %d\n", c.dropped.Load())
	p("# HELP bgw_router_certified_total Packets whose source their publisher certified.\n# TYPE bgw_router_certified_total counter\nbgw_router_certified_total %d\n", c.certified.Load())
	p("# HELP bgw_router_not_certified_total Packets under a certified rule whose source their publisher did not certify.\n# TYPE bgw_router_not_certified_total counter\nbgw_router_not_certified_total %d\n", c.refused.Load())
}
