package transit

import (
	"encoding/hex"
	"fmt"
	"testing"
	"time"

	"github.com/lightwebinc/bgateway/internal/policy"
)

// doorFeed is a feed generated at gen listing one channel.
func doorFeed(t *testing.T, gen time.Time, ch [32]byte, payer [33]byte, schema, state string) *policy.Feed {
	t.Helper()
	doc := fmt.Sprintf(`{"v":1,"generated_at":%q,"credit_window_ms":10000,"throttle":{"bytes_per_second":1000,"packets_per_second":1},"publishers":{},"channels":{%q:{"payer":%q,"schema":%q,"state":%q}}}`,
		gen.UTC().Format("2006-01-02T15:04:05Z"), hex.EncodeToString(ch[:]), hex.EncodeToString(payer[:]), schema, state)
	f, err := policy.ParseFeed([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// The door's table: each feed state, a channel not listed, listed under
// another payer or schema, a neighbor with no channel, and a stale feed,
// which slows a funded neighbor and never lifts a stop.
func TestDoorVerdicts(t *testing.T) {
	a := [33]byte{0x02, 0x79, 0xbe, 0x66, 0x7e, 0xf9, 0xdc, 0xbb, 0xac, 0x55, 0xa0, 0x62, 0x95, 0xce, 0x87, 0x0b, 0x07, 0x02, 0x9b, 0xfc, 0xdb, 0x2d, 0xce, 0x28, 0xd9, 0x59, 0xf2, 0x81, 0x5b, 0x16, 0xf8, 0x17, 0x98}
	other := [33]byte{0x02, 0xc6, 0x04, 0x7f, 0x94, 0x41, 0xed, 0x7d, 0x6d, 0x30, 0x45, 0x40, 0x6e, 0x95, 0xc0, 0x7c, 0xd8, 0x5c, 0x77, 0x8e, 0x4b, 0x8c, 0xef, 0x3c, 0xa7, 0xab, 0xac, 0x09, 0xb9, 0x5c, 0x70, 0x9e, 0xe5}
	ch := [32]byte{0xa1}
	t0 := time.Now().Truncate(time.Second)
	now := t0
	for _, tc := range []struct {
		name          string
		payer         [33]byte
		schema, state string
		regs          bool
		want          Verdict
	}{
		{"funded", a, "flow5-v1", "funded", true, Pass},
		{"throttled", a, "flow5-v1", "throttled", true, Slow},
		{"dropped", a, "flow5-v1", "dropped", true, Stop},
		{"another payer", other, "flow5-v1", "funded", true, Stop},
		{"a router's channel", a, "gateway-v1", "funded", true, Stop},
		{"no channel named", a, "flow5-v1", "funded", false, Stop},
	} {
		f, err := policy.NewFunded(policy.FundedRule{}, 1500)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Apply(doorFeed(t, t0, ch, tc.payer, tc.schema, tc.state), now); err != nil {
			t.Fatal(err)
		}
		regs := map[[33]byte][32]byte{}
		if tc.regs {
			regs[a] = ch
		}
		d, err := NewDoor(f, regs, func() time.Time { return now })
		if err != nil {
			t.Fatal(err)
		}
		if got := d.Judge(a); got != tc.want {
			t.Fatalf("%s: %s, want %s", tc.name, got, tc.want)
		}
	}

	// Slow: the bucket's one packet passes, the next waits a second.
	f, _ := policy.NewFunded(policy.FundedRule{}, 1500)
	_ = f.Apply(doorFeed(t, t0, ch, a, "flow5-v1", "throttled"), now)
	d, _ := NewDoor(f, map[[33]byte][32]byte{a: ch}, func() time.Time { return now })
	if ok, v := d.Admit(a, 500); !ok || v != Slow {
		t.Fatalf("first while slow: %v %s", ok, v)
	}
	if ok, _ := d.Admit(a, 500); ok {
		t.Fatal("second within the second passed")
	}
	now = now.Add(1100 * time.Millisecond)
	if ok, _ := d.Admit(a, 500); !ok {
		t.Fatal("a second later it did not pass")
	}

	// Stale: funded becomes slow; stopped stays stopped, and so does a
	// channel the last fresh feed did not list as this neighbor's.
	for _, tc := range []struct {
		state string
		payer [33]byte
		want  Verdict
	}{{"funded", a, Slow}, {"dropped", a, Stop}, {"funded", other, Stop}} {
		now = t0
		f, _ := policy.NewFunded(policy.FundedRule{}, 1500)
		_ = f.Apply(doorFeed(t, t0, ch, tc.payer, "flow5-v1", tc.state), now)
		d, _ := NewDoor(f, map[[33]byte][32]byte{a: ch}, func() time.Time { return now })
		now = t0.Add(time.Minute)
		if got := d.Judge(a); got != tc.want {
			t.Fatalf("stale %s: %s, want %s", tc.state, got, tc.want)
		}
	}
	if _, err := NewDoor(nil, nil, nil); err == nil {
		t.Fatal("a door with no rule")
	}
}
