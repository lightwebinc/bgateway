package pubsink

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
)

// naiveUDP6Sum is an independent checksum: build the RFC 8200 pseudo-header
// as bytes, append the datagram, sum 16-bit words in 64 bits, fold once.
func naiveUDP6Sum(p []byte) uint16 {
	u := p[IPv6HeaderSize:]
	var buf []byte
	buf = append(buf, p[8:40]...)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(u)))
	buf = append(buf, 0, 0, 0, 17)
	buf = append(buf, u...)
	if len(buf)%2 == 1 {
		buf = append(buf, 0)
	}
	var s uint64
	for i := 0; i < len(buf); i += 2 {
		s += uint64(binary.BigEndian.Uint16(buf[i:]))
	}
	for s > 0xffff {
		s = s&0xffff + s>>16
	}
	return uint16(s)
}

func TestSyntheticPackets(t *testing.T) {
	for _, size := range append(StandardSizes, MinSyntheticSize, 1281, 9000) {
		src, err := NewSyntheticSource(size)
		if err != nil {
			t.Fatal(err)
		}
		a, b := src.Next(), src.Next()
		if len(a) != size || bytes.Equal(a, b) {
			t.Fatalf("size %d: len %d, distinct %v", size, len(a), !bytes.Equal(a, b))
		}
		for _, p := range [][]byte{a, b} {
			if err := CheckUDP6(p); err != nil {
				t.Fatalf("size %d: %v", size, err)
			}
			if got := naiveUDP6Sum(p); got != 0xffff {
				t.Fatalf("size %d: independent sum %#x", size, got)
			}
		}
		bad := bytes.Clone(a)
		bad[len(bad)-1] ^= 1
		if err := CheckUDP6(bad); !errors.Is(err, ErrPacket) {
			t.Fatalf("size %d: tampered packet passed", size)
		}
	}
	for _, size := range []int{MinSyntheticSize - 1, 9001} {
		if _, err := NewSyntheticSource(size); !errors.Is(err, ErrPacketSize) {
			t.Fatalf("size %d accepted", size)
		}
	}
}

func ether(et uint16, payload []byte, vlan bool) []byte {
	f := make([]byte, 12, 18+len(payload)+64)
	if vlan {
		f = binary.BigEndian.AppendUint16(f, 0x8100)
		f = binary.BigEndian.AppendUint16(f, 7)
	}
	f = binary.BigEndian.AppendUint16(f, et)
	return append(f, payload...)
}

func ipv4(total int) []byte {
	p := make([]byte, total)
	p[0] = 0x45
	binary.BigEndian.PutUint16(p[2:4], uint16(total))
	p[9] = 17
	return p
}

func TestPcapEthernet(t *testing.T) {
	src, _ := NewSyntheticSource(1280)
	small, _ := NewSyntheticSource(64)
	var buf bytes.Buffer
	w, err := NewPcapWriter(&buf, LinkEthernet)
	if err != nil {
		t.Fatal(err)
	}
	want := [][]byte{src.Next(), small.Next(), src.Next(), ipv4(28)}
	_ = w.Write(1_000_000, ether(0x86dd, want[0], false), 0)
	_ = w.Write(1_000_001, ether(0x0806, make([]byte, 28), false), 0) // ARP: skipped
	_ = w.Write(1_000_002, ether(0x86dd, want[1], true), 0)           // VLAN tagged
	cut := src.Next()
	_ = w.Write(1_000_003, ether(0x86dd, cut[:200], false), 14+len(cut)) // snaplen cut: skipped
	_ = w.Write(1_000_004, ether(0x86dd, want[2], false), 0)
	padded := append(bytes.Clone(want[3]), make([]byte, 18)...) // Ethernet minimum-frame padding
	_ = w.Write(1_000_005, ether(0x0800, padded, false), 0)

	r, err := NewPcapReader(&buf)
	if err != nil {
		t.Fatal(err)
	}
	var got [][]byte
	for {
		p, err := r.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, p)
	}
	if len(got) != len(want) {
		t.Fatalf("got %d packets, want %d (stats %+v)", len(got), len(want), r.Stats)
	}
	for i := range want {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("packet %d differs (len %d want %d)", i, len(got[i]), len(want[i]))
		}
	}
	if r.Stats.NonIP != 1 || r.Stats.Truncated != 1 || r.Stats.Records != 6 || r.LastTime != 1_000_005 {
		t.Fatalf("stats %+v last %d", r.Stats, r.LastTime)
	}
}

func TestPcapRawAndHeaders(t *testing.T) {
	src, _ := NewSyntheticSource(512)
	var buf bytes.Buffer
	w, _ := NewPcapWriter(&buf, LinkRaw)
	p := src.Next()
	_ = w.Write(5, p, 0)
	raw := buf.Bytes()

	// Big-endian nanosecond header, same record.
	be := bytes.Clone(raw)
	binary.BigEndian.PutUint32(be[0:4], pcapMagicNano)
	binary.BigEndian.PutUint16(be[4:6], 2)
	binary.BigEndian.PutUint16(be[6:8], 4)
	binary.BigEndian.PutUint32(be[16:20], 65535)
	binary.BigEndian.PutUint32(be[20:24], LinkRaw)
	h := be[24:40]
	binary.BigEndian.PutUint32(h[0:4], 1)
	binary.BigEndian.PutUint32(h[4:8], 5000)
	binary.BigEndian.PutUint32(h[8:12], uint32(len(p)))
	binary.BigEndian.PutUint32(h[12:16], uint32(len(p)))
	for name, data := range map[string][]byte{"le": raw, "be-nano": be} {
		r, err := NewPcapReader(bytes.NewReader(data))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		got, err := r.Next()
		if err != nil || !bytes.Equal(got, p) {
			t.Fatalf("%s: %v", name, err)
		}
		if _, err := r.Next(); err != io.EOF {
			t.Fatalf("%s: want EOF, got %v", name, err)
		}
	}

	// pcapng, garbage, unsupported link type.
	ng := make([]byte, 24)
	binary.LittleEndian.PutUint32(ng, pcapngMagic)
	if _, err := NewPcapReader(bytes.NewReader(ng)); !errors.Is(err, ErrPcapNG) {
		t.Fatal(err)
	}
	if _, err := NewPcapReader(bytes.NewReader(make([]byte, 24))); !errors.Is(err, ErrPcap) {
		t.Fatal(err)
	}
	bad := bytes.Clone(raw)
	binary.LittleEndian.PutUint32(bad[20:24], 147)
	if _, err := NewPcapReader(bytes.NewReader(bad)); !errors.Is(err, ErrPcapLink) {
		t.Fatal(err)
	}

	// A record length above the bound is refused before any allocation.
	huge := bytes.Clone(raw[:40])
	binary.LittleEndian.PutUint32(huge[24+8:24+12], 0xfffffff0)
	r, _ := NewPcapReader(bytes.NewReader(huge))
	if _, err := r.Next(); !errors.Is(err, ErrPcap) {
		t.Fatal(err)
	}
	// A body cut off mid-record.
	r, _ = NewPcapReader(bytes.NewReader(raw[:len(raw)-10]))
	if _, err := r.Next(); !errors.Is(err, ErrPcap) {
		t.Fatal(err)
	}
}

func TestPcapLinuxCookedAndNull(t *testing.T) {
	src, _ := NewSyntheticSource(64)
	p := src.Next()
	cases := map[uint32][]byte{
		LinkSLL:  append(append(make([]byte, 14), 0x86, 0xdd), p...),
		LinkSLL2: append(append([]byte{0x86, 0xdd}, make([]byte, 18)...), p...),
		LinkNull: append([]byte{30, 0, 0, 0}, p...),
	}
	for link, frame := range cases {
		var buf bytes.Buffer
		w, _ := NewPcapWriter(&buf, link)
		_ = w.Write(1, frame, 0)
		r, err := NewPcapReader(&buf)
		if err != nil {
			t.Fatal(err)
		}
		got, err := r.Next()
		if err != nil || !bytes.Equal(got, p) {
			t.Fatalf("link %d: %v", link, err)
		}
	}
}
