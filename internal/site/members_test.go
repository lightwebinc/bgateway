package site

import (
	"context"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/grants"
)

// group is a group a test fills.
type group struct {
	mu sync.Mutex
	in map[[33]byte]bool
	// read, when set, is called once after the next view is taken.
	read func()
}

func (g *group) View(time.Time) func([33]byte) bool {
	g.mu.Lock()
	in, read := maps.Clone(g.in), g.read
	g.read = nil
	g.mu.Unlock()
	if read != nil {
		read()
	}
	return func(key [33]byte) bool { return in[key] }
}

// onRead has f called once, after the next view of the group is taken and
// before the reader uses it.
func (g *group) onRead(f func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.read = f
}

func (g *group) set(key [33]byte, in bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.in[key] = in
}

// A member holds a live grant and is in the group. A batch on the topic
// signed by a key with a grant that is outside the group is refused under
// its own counter; the same key is taken once it is in the group, and cut
// off again when it leaves. A network whose group is not read takes every
// key with a live grant.
func TestTopicMembers(t *testing.T) {
	const topic = "tm_site_members"
	w := &world{t: t, tr: &goldentest.Tracker{Roots: map[uint32]string{}, Tip: 1000}, height: 960}
	net := objfmt.TopicID(topic)
	a, b, c := w.gateway(0x61, topic), w.gateway(0x62, topic), w.gateway(0x63, topic)
	tab := &grants.Table{Network: net, Sequence: 1, Issued: 1, Expiry: 1 << 40,
		Grants: []grants.Grant{grantOf(net, a, "2001:db8:a::/48"), grantOf(net, b, "2001:db8:b::/48"), grantOf(net, c, "2001:db8:b::/48")},
		Routes: []grants.Route{routeOf(net, a, "a", "2001:db8:a::/64"), routeOf(net, b, "b", "2001:db8:b::/64"), routeOf(net, c, "b", "2001:db8:b::/64")}}
	acap := newCapture(t)
	w.start(a, tab, true, acap.ln.Addr().String())
	grp := &group{in: map[[33]byte]bool{b.id: true}}
	w.group = grp
	bcap := newCapture(t)
	w.start(b, tab, true, bcap.ln.Addr().String())
	w.group = nil
	w.start(c, tab, true)
	linked(t, a, b, c)

	now := time.Now()
	if b.n.Member(a.id, now) || !b.n.Member(b.id, now) || !c.n.Member(a.id, now) {
		t.Fatal("members before a joins the group")
	}
	if got := b.n.Members(now); len(got) != 1 || got[0] != b.id {
		t.Fatalf("b's members: %x", got)
	}
	if got := c.n.Members(now); len(got) != 3 {
		t.Fatalf("with no group read, %d members of 3 grants", len(got))
	}
	// A key in the group with no grant is no member.
	var stranger [33]byte
	stranger[0], stranger[1] = 2, 0x99
	grp.set(stranger, true)
	if b.n.Member(stranger, now) {
		t.Fatal("a key in the group with no grant is a member")
	}

	sent := 0
	show := func() (delivered, refused uint64) {
		t.Helper()
		sent++
		a.n.Out(udp("2001:db8:a::10", "ff15::97", uint16(sent), 10))
		wait(t, "a's batch", func() bool { return len(acap.records(t)) == sent })
		in, no := took(b), b.n.Counters.TopicNotMember.Load()
		b.n.Delivery(context.Background(), acap.records(t)[sent-1])
		return took(b) - in, b.n.Counters.TopicNotMember.Load() - no
	}
	if in, no := show(); in != 0 || no != 1 {
		t.Fatalf("a grant and outside the group: delivered %d, refused %d", in, no)
	}
	// The gateway that reads no group takes the same batch.
	c.n.Delivery(context.Background(), acap.records(t)[0])
	if took(c) != 1 || c.n.Counters.TopicNotMember.Load() != 0 {
		t.Fatal("with no group read, a key with a live grant was refused")
	}
	grp.set(a.id, true)
	if in, no := show(); in != 1 || no != 0 {
		t.Fatalf("in the group: delivered %d, refused %d", in, no)
	}
	grp.set(a.id, false)
	if in, no := show(); in != 0 || no != 1 {
		t.Fatalf("removed from the group: delivered %d, refused %d", in, no)
	}
	// A gateway that is not a member itself sends nothing on the topic:
	// every other gateway would refuse it, and the stamp would be spent.
	b.n.Out(udp("2001:db8:b::10", "ff15::97", 1, 10))
	wait(t, "b's batch as a member", func() bool { return len(bcap.records(t)) == 1 })
	left := b.st.used()
	grp.set(b.id, false)
	b.n.Out(udp("2001:db8:b::10", "ff15::97", 2, 10))
	wait(t, "b's packet as no member", func() bool { return b.n.Snapshot()["out_not_member"] == 1 })
	if len(bcap.records(t)) != 1 || b.n.Counters.OutTopic.Load() != 1 || b.st.used() != left {
		t.Fatalf("a gateway outside the group sent on the topic: %d records, %d stamps used, was %d", len(bcap.records(t)), b.st.used(), left)
	}
	grp.set(b.id, true)
	b.n.Out(udp("2001:db8:b::10", "ff15::97", 3, 10))
	wait(t, "b's batch as a member again", func() bool { return len(bcap.records(t)) == 2 })
	if b.n.Snapshot()["topic_not_member"] != 2 {
		t.Fatalf("snapshot: %v", b.n.Snapshot()["topic_not_member"])
	}
}
