package site

import (
	"context"
	"fmt"
	"net/netip"
	"strings"
	"sync"
	"testing"

	"github.com/lightwebinc/bcommon/bca"
	"github.com/lightwebinc/bcommon/headerwork"

	"github.com/lightwebinc/bgateway/internal/bcatest"
	"github.com/lightwebinc/bgateway/internal/certspend"
	"github.com/lightwebinc/bgateway/internal/certspend/spendtest"
	"github.com/lightwebinc/bgateway/internal/grants"
)

// spent is a spend view under which every output is spent: every
// registration has been taken back.
type spent struct{}

func (spent) Spender(context.Context, string, uint32) (string, error) {
	return "00", nil
}

// certWorld is three gateways where a shows certificates on its links:
// one for good (in a's grant), one under another key, one mined in a block
// the checkers' chain does not hold, and one for an address outside a's
// grant. a tells itself its grant is wide, so its own out path lets every
// source through and b1 and b2 do the judging.
type certWorld struct {
	w                                   *world
	a, b1, b2                           *gw
	good, otherKey, otherChain, outside netip.Addr
	mu                                  sync.Mutex
	logs                                []string
}

func newCertWorld(t *testing.T, seed byte, certified bool, spends bca.SpendView) *certWorld {
	t.Helper()
	w, a, b1, b2, tab := three(t, "tm_site_test", false, seed)
	cw := &certWorld{w: w, a: a, b1: b1, b2: b2}
	w.logf = func(format string, args ...any) {
		cw.mu.Lock()
		cw.logs = append(cw.logs, fmt.Sprintf(format, args...))
		cw.mu.Unlock()
	}
	store, elsewhere := headerwork.NewStore(), headerwork.NewStore()
	good, ga := bcatest.Certs(t, a.w, orig, store, 700, netip.MustParsePrefix("2001:db8:a:1::/64"), 1)
	other, oa := bcatest.Certs(t, b1.w, orig, store, 701, netip.MustParsePrefix("2001:db8:a:2::/64"), 1)
	chain, ca := bcatest.Certs(t, a.w, orig, elsewhere, 702, netip.MustParsePrefix("2001:db8:a:3::/64"), 1)
	out, xa := bcatest.Certs(t, a.w, orig, store, 703, netip.MustParsePrefix("2001:db8:f:1::/64"), 1)
	cw.good, cw.otherKey, cw.otherChain, cw.outside = ga[0], oa[0], ca[0], xa[0]
	a.certs = [][]byte{good[0], other[0], chain[0], out[0]}
	w.certified = certified
	w.certParams = bca.Lab(bca.FromStore(store), 1)
	if spends == nil {
		spends = unspentView{}
	}
	w.certParams.Spends = spends
	wide := *tab
	wide.Grants = append([]grants.Grant(nil), tab.Grants...)
	wide.Grants[0] = grantOf(tab.Network, a, "2001:db8::/32") // what a tells itself
	w.start(a, &wide, false)
	w.start(b1, tab, false)
	w.start(b2, tab, false)
	linked(t, a, b1, b2)
	return cw
}

// sum is a counter summed over b1 and b2.
func (cw *certWorld) sum(name string) uint64 {
	return cw.b1.n.Snapshot()[name] + cw.b2.n.Snapshot()[name]
}

// send sends one packet from each source to site b, and waits until b1
// and b2 have judged them all.
func (cw *certWorld) send(t *testing.T, srcs ...netip.Addr) {
	t.Helper()
	before := cw.sum("in_packets")
	for i, s := range srcs {
		cw.a.n.Out(udp(s.String(), "2001:db8:b::10", uint16(100+i), 10)) //nolint:gosec // a handful
	}
	judged := func() uint64 {
		return cw.sum("in_source") + cw.sum("in_not_certified") + cw.sum("in_delivered")
	}
	wait(t, "the batches", func() bool {
		return cw.sum("in_packets") == before+uint64(len(srcs)) && judged() == cw.sum("in_packets")
	})
}

func (cw *certWorld) warnings() []string {
	cw.mu.Lock()
	defer cw.mu.Unlock()
	var out []string
	for _, l := range cw.logs {
		if strings.HasPrefix(l, "certified sources:") {
			out = append(out, l)
		}
	}
	return out
}

// TestCertifiedSourcesOn: with Certified, a source the signer holds under
// its own grant is delivered only when the signer showed a certificate for
// it on its link that the link's own check took. A certificate under
// another key, or mined in a block the gateway's chain does not hold,
// certifies nothing; an address outside the signer's grant is refused for
// its source, certified or not. Refusals are counted and logged once per
// signer.
func TestCertifiedSourcesOn(t *testing.T) {
	cw := newCertWorld(t, 0xc0, true, nil)
	// Each of b1 and b2 checks a's four certificates: the good one and the
	// one outside a's grant verify, the other two do not.
	wait(t, "the certificates", func() bool { return cw.sum("link_certs") == 4 && cw.sum("link_cert_refused") == 4 })
	uncertified := netip.MustParseAddr("2001:db8:a::10")
	cw.send(t, cw.good, uncertified, uncertified, cw.otherKey, cw.otherChain, cw.outside)
	if d := cw.sum("in_delivered"); d != 1 {
		t.Errorf("%d delivered, want 1 (the certified source)", d)
	}
	if r := cw.sum("in_not_certified"); r != 4 {
		t.Errorf("in_not_certified %d, want 4", r)
	}
	if r := cw.sum("in_source"); r != 1 {
		t.Errorf("in_source %d, want 1 (outside a's grant)", r)
	}
	// Once per signer at each gateway that refuses: at most one line each
	// at b1 and b2, however many packets.
	cw.send(t, uncertified, uncertified)
	if n := len(cw.warnings()); n < 1 || n > 2 {
		t.Errorf("%d warnings, want one per refusing gateway: %q", n, cw.warnings())
	}
}

// TestCertifiedSourcesTakenBack: a certificate whose registration has been
// spent (taken back) certifies nothing when the gateway checks spends.
func TestCertifiedSourcesTakenBack(t *testing.T) {
	cw := newCertWorld(t, 0xc8, true, spent{})
	wait(t, "the certificates", func() bool { return cw.sum("link_cert_refused") == 8 })
	cw.send(t, cw.good)
	if d, r := cw.sum("in_delivered"), cw.sum("in_not_certified"); d != 0 || r != 1 {
		t.Errorf("delivered %d, in_not_certified %d, want 0 and 1", d, r)
	}
}

// TestCertifiedSpentBefore: through the spend view the gateways run with
// (certspend over a node's asset API), a registration spent before its
// certificate arrives is refused at acceptance.
func TestCertifiedSpentBefore(t *testing.T) {
	n := spendtest.New(t)
	n.SpendAll()
	view, err := certspend.Parse([]string{n.Spec()}, true)
	if err != nil {
		t.Fatal(err)
	}
	cw := newCertWorld(t, 0xc9, true, view)
	wait(t, "the certificates", func() bool { return cw.sum("link_cert_refused") == 8 })
	if c := cw.sum("link_certs"); c != 0 {
		t.Fatalf("%d certificates taken over spent registrations", c)
	}
	cw.send(t, cw.good)
	if d, r := cw.sum("in_delivered"), cw.sum("in_not_certified"); d != 0 || r != 1 {
		t.Errorf("delivered %d, in_not_certified %d, want 0 and 1", d, r)
	}
}

// TestCertifiedSourcesOff: off, the default, certificates shown are skipped
// as before and sources are judged by the grants alone.
func TestCertifiedSourcesOff(t *testing.T) {
	cw := newCertWorld(t, 0xd0, false, nil)
	wait(t, "the certificates", func() bool { return cw.sum("link_skipped") == 8 })
	cw.send(t, cw.good, netip.MustParseAddr("2001:db8:a::10"), cw.otherKey, cw.outside)
	if d := cw.sum("in_delivered"); d != 3 {
		t.Errorf("%d delivered, want 3", d)
	}
	if r := cw.sum("in_not_certified") + cw.sum("link_certs") + cw.sum("link_cert_refused"); r != 0 {
		t.Errorf("certificates looked at with the option off: %d", r)
	}
	if len(cw.warnings()) != 0 {
		t.Errorf("warnings with the option off: %q", cw.warnings())
	}
}

// unspentView says every output is unspent.
type unspentView struct{}

func (unspentView) Spender(context.Context, string, uint32) (string, error) { return "", nil }
