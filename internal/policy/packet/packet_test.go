package packet

import (
	"encoding/binary"
	"errors"
	"net/netip"
	"testing"
)

var (
	src6 = netip.MustParseAddrPort("[2001:db8:1::10]:4000")
	dst6 = netip.MustParseAddrPort("[2001:db8:2::20]:5000")
	src4 = netip.MustParseAddrPort("192.0.2.10:4000")
	dst4 = netip.MustParseAddrPort("198.51.100.20:5000")
)

func TestParseBuilt(t *testing.T) {
	for _, b := range [][]byte{
		BuildUDP(src6, dst6, 64, []byte("hello")),
		BuildTCP(src6, dst6, 64, 1, []byte("hello")),
		BuildUDP(src4, dst4, 64, []byte("hello")),
		BuildTCP(src4, dst4, 64, 1, []byte("hello")),
	} {
		in, err := Parse(b)
		if err != nil {
			t.Fatal(err)
		}
		if in.SrcPort != 4000 || in.DstPort != 5000 || !in.HasPorts || in.HopLimit != 64 {
			t.Fatalf("info %+v", in)
		}
		if ok, err := L4ChecksumValid(b); !ok || err != nil {
			t.Fatalf("built checksum invalid: %v", err)
		}
		b[len(b)-1] ^= 1
		if ok, _ := L4ChecksumValid(b); ok {
			t.Fatal("corrupt payload passes checksum")
		}
	}
}

func TestParseRefusesEveryTruncation(t *testing.T) {
	for _, b := range [][]byte{BuildUDP(src6, dst6, 64, []byte("x")), BuildTCP(src4, dst4, 64, 1, nil)} {
		for n := 0; n < len(b); n++ {
			if _, err := Parse(b[:n]); err == nil {
				t.Fatalf("prefix %d of %d accepted", n, len(b))
			}
		}
	}
}

func TestIPv4HeaderChecksum(t *testing.T) {
	b := BuildUDP(src4, dst4, 64, nil)
	b[8]--
	if _, err := Parse(b); !errors.Is(err, ErrChecksum) {
		t.Fatalf("stale header checksum: %v", err)
	}
}

func TestIPv6ExtensionHeaders(t *testing.T) {
	base := BuildUDP(src6, dst6, 64, []byte("payload"))
	// Insert a hop-by-hop header (8 bytes, PadN) and a fragment header.
	hbh := []byte{ProtoFragment, 0, 1, 4, 0, 0, 0, 0}
	frag := []byte{ProtoUDP, 0, 0, 0, 0, 0, 0, 1} // offset 0, M clear: atomic fragment
	b := append(append(append(append([]byte{}, base[:40]...), hbh...), frag...), base[40:]...)
	b[6] = ProtoHopByHop
	binary.BigEndian.PutUint16(b[4:], uint16(len(b)-40))
	in, err := Parse(b)
	if err != nil {
		t.Fatal(err)
	}
	if in.Proto != ProtoUDP || in.L4 != 56 || !in.Fragment || in.Later || in.DstPort != 5000 {
		t.Fatalf("info %+v", in)
	}
	// A later fragment carries no ports.
	b[48+2] = 0x01
	if in, err = Parse(b); err != nil || in.HasPorts || !in.Later {
		t.Fatalf("later fragment %+v %v", in, err)
	}
	// A chain longer than the bound.
	long := append([]byte{}, base[:40]...)
	long[6] = ProtoDstOpts
	for i := 0; i < MaxExtHeaders+1; i++ {
		long = append(long, ProtoDstOpts, 0, 1, 4, 0, 0, 0, 0)
	}
	long = append(long, base[40:]...)
	binary.BigEndian.PutUint16(long[4:], uint16(len(long)-40))
	if _, err := Parse(long); !errors.Is(err, ErrExt) {
		t.Fatalf("long chain: %v", err)
	}
	// An extension header that declares more than remains.
	over := append([]byte{}, b...)
	over[41] = 200
	if _, err := Parse(over); !errors.Is(err, ErrShort) {
		t.Fatalf("overlong extension header: %v", err)
	}
}

func TestLengthMismatch(t *testing.T) {
	b := BuildUDP(src6, dst6, 64, []byte("abc"))
	if _, err := Parse(append(b, 0)); !errors.Is(err, ErrLength) {
		t.Fatalf("trailing byte: %v", err)
	}
	if _, err := Parse([]byte{0x70, 0, 0}); !errors.Is(err, ErrVersion) {
		t.Fatal("version 7 accepted")
	}
}

// withRouting6 inserts a type 4 Routing header (one segment) with the given
// segments left.
func withRouting6(base []byte, left byte, seg [16]byte) []byte {
	rh := append([]byte{base[6], 2, 4, left, 0, 0, 0, 0}, seg[:]...)
	b := append(append(append([]byte{}, base[:40]...), rh...), base[40:]...)
	b[6] = ProtoRouting
	binary.BigEndian.PutUint16(b[4:], uint16(len(b)-40))
	return b
}

// withOptions4 inserts IPv4 options (padded to a word) and refreshes the
// header checksum.
func withOptions4(base []byte, opts []byte) []byte {
	for len(opts)%4 != 0 {
		opts = append(opts, 0)
	}
	b := append(append(append([]byte{}, base[:20]...), opts...), base[20:]...)
	b[0] = 0x40 | byte((20+len(opts))/4)
	binary.BigEndian.PutUint16(b[2:], uint16(len(b)))
	b[10], b[11] = 0, 0
	binary.BigEndian.PutUint16(b[10:], ^uint16(Checksum16(0, b[:20+len(opts)])))
	return b
}

func TestSourceRouteDetected(t *testing.T) {
	far := [16]byte{0x20, 0x01, 0x0d, 0xb8, 0xde, 0xad, 15: 1}
	base6 := BuildUDP(src6, dst6, 64, []byte("payload"))
	in, err := Parse(withRouting6(base6, 1, far))
	if err != nil || !in.SourceRouted || in.Proto != ProtoUDP || in.DstPort != 5000 {
		t.Fatalf("SRH with segments left: %+v %v", in, err)
	}
	if in, err = Parse(withRouting6(base6, 0, far)); err != nil || in.SourceRouted {
		t.Fatalf("SRH exhausted: %+v %v", in, err)
	}
	if in, err = Parse(base6); err != nil || in.SourceRouted {
		t.Fatalf("plain v6: %+v %v", in, err)
	}

	base4 := BuildUDP(netip.MustParseAddrPort("192.0.2.1:1"), netip.MustParseAddrPort("198.51.100.1:5000"), 64, []byte("x"))
	for name, c := range map[string]struct {
		opts []byte
		sr   bool
		bad  bool
	}{
		"LSRR":            {opts: []byte{0x83, 7, 4, 203, 0, 113, 9}, sr: true},
		"SSRR after NOP":  {opts: []byte{0x01, 0x89, 7, 4, 203, 0, 113, 9}, sr: true},
		"record route":    {opts: []byte{0x07, 7, 4, 0, 0, 0, 0}},
		"end of list":     {opts: []byte{0x00, 0x83, 7}},
		"length past end": {opts: []byte{0x83, 9, 4, 203}, bad: true},
		"length below 2":  {opts: []byte{0x44, 1, 0, 0}, bad: true},
	} {
		in, err := Parse(withOptions4(base4, c.opts))
		switch {
		case c.bad && !errors.Is(err, ErrHeader):
			t.Errorf("%s: want ErrHeader, got %+v %v", name, in, err)
		case !c.bad && (err != nil || in.SourceRouted != c.sr || in.DstPort != 5000):
			t.Errorf("%s: %+v %v", name, in, err)
		}
	}
}
