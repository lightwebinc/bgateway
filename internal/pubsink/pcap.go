package pubsink

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/lightwebinc/bgateway/internal/record"
)

// Classic pcap (the libpcap file format, not pcapng) constants.
const (
	pcapGlobalHeaderSize = 24
	pcapRecordHeaderSize = 16
	// MaxPcapRecord bounds one captured record whatever the file's snaplen
	// claims (the largest snaplen libpcap writes).
	MaxPcapRecord = 262144

	pcapMagicMicro = 0xa1b2c3d4
	pcapMagicNano  = 0xa1b23c4d
	pcapngMagic    = 0x0a0d0d0a
)

// Link types the reader understands.
const (
	LinkNull     = 0   // BSD loopback: 4-byte address family
	LinkEthernet = 1   // Ethernet II, with up to two VLAN tags
	LinkRaw      = 101 // raw IP
	LinkSLL      = 113 // Linux cooked v1
	LinkIPv4     = 228
	LinkIPv6     = 229
	LinkSLL2     = 276 // Linux cooked v2
	linkRawBSD1  = 12  // DLT_RAW on most BSDs
	linkRawBSD2  = 14  // DLT_RAW on OpenBSD
)

// Errors.
var (
	ErrPcap       = errors.New("pubsink: malformed pcap")
	ErrPcapNG     = errors.New("pubsink: pcapng is not supported; convert with editcap -F pcap")
	ErrPcapLink   = errors.New("pubsink: unsupported pcap link type")
	errNotIP      = errors.New("not IP")
	errTruncated  = errors.New("truncated")
	errJumbogram  = errors.New("jumbogram")
	errEtherShort = errors.New("short link header")
)

// PcapStats counts what a PcapReader saw.
type PcapStats struct {
	Records   int // pcap records read
	Packets   int // complete IP packets returned
	NonIP     int // frames that do not carry IPv4 or IPv6
	Truncated int // packets cut short by the capture's snaplen
	Oversize  int // packets above record.MaxPacketSize
}

// PcapReader reads complete raw IP packets (no link header) from a classic
// pcap stream. Every record length is bounded before a buffer is sized for
// it; frames that are not IP, packets the capture truncated, and packets too
// big for a batch record are skipped and counted.
type PcapReader struct {
	r        io.Reader
	order    binary.ByteOrder
	link     uint32
	snaplen  uint32
	nano     bool
	hdr      [pcapRecordHeaderSize]byte
	buf      []byte
	Stats    PcapStats
	LastTime int64 // capture timestamp of the last packet returned, unix microseconds
	// AnySize returns packets of any size, for a reader that dissects a
	// capture rather than batching it (GRO hands a capture outer segments
	// far above record.MaxPacketSize).
	AnySize bool
}

// NewPcapReader reads and checks the global header.
func NewPcapReader(r io.Reader) (*PcapReader, error) {
	var g [pcapGlobalHeaderSize]byte
	if _, err := io.ReadFull(r, g[:]); err != nil {
		return nil, fmt.Errorf("%w: global header: %v", ErrPcap, err)
	}
	p := &PcapReader{r: r}
	switch {
	case binary.LittleEndian.Uint32(g[0:4]) == pcapMagicMicro:
		p.order = binary.LittleEndian
	case binary.LittleEndian.Uint32(g[0:4]) == pcapMagicNano:
		p.order, p.nano = binary.LittleEndian, true
	case binary.BigEndian.Uint32(g[0:4]) == pcapMagicMicro:
		p.order = binary.BigEndian
	case binary.BigEndian.Uint32(g[0:4]) == pcapMagicNano:
		p.order, p.nano = binary.BigEndian, true
	case binary.LittleEndian.Uint32(g[0:4]) == pcapngMagic:
		return nil, ErrPcapNG
	default:
		return nil, fmt.Errorf("%w: magic %x", ErrPcap, g[0:4])
	}
	if major := p.order.Uint16(g[4:6]); major != 2 {
		return nil, fmt.Errorf("%w: version %d", ErrPcap, major)
	}
	p.snaplen = p.order.Uint32(g[16:20])
	if p.snaplen == 0 || p.snaplen > MaxPcapRecord {
		p.snaplen = MaxPcapRecord
	}
	// The upper bits of the link-type field carry FCS information.
	p.link = p.order.Uint32(g[20:24]) & 0xffff
	switch p.link {
	case LinkNull, LinkEthernet, LinkRaw, LinkSLL, LinkIPv4, LinkIPv6, LinkSLL2, linkRawBSD1, linkRawBSD2:
	default:
		return nil, fmt.Errorf("%w: %d", ErrPcapLink, p.link)
	}
	return p, nil
}

// LinkType is the file's link type.
func (p *PcapReader) LinkType() uint32 { return p.link }

// Next returns the next complete IP packet as a fresh slice, or io.EOF at a
// clean end of file. A record cut off mid-way is an ErrPcap error. A packet
// the capture's snaplen cut short is detected from its IP length field
// (declared longer than captured) and skipped.
func (p *PcapReader) Next() ([]byte, error) {
	for {
		if _, err := io.ReadFull(p.r, p.hdr[:]); err != nil {
			if errors.Is(err, io.EOF) {
				return nil, io.EOF
			}
			return nil, fmt.Errorf("%w: record header: %v", ErrPcap, err)
		}
		sec := int64(p.order.Uint32(p.hdr[0:4]))
		frac := int64(p.order.Uint32(p.hdr[4:8]))
		incl := p.order.Uint32(p.hdr[8:12])
		if incl > p.snaplen {
			return nil, fmt.Errorf("%w: record of %d bytes exceeds the %d-byte bound", ErrPcap, incl, p.snaplen)
		}
		if cap(p.buf) < int(incl) {
			p.buf = make([]byte, incl)
		}
		frame := p.buf[:incl]
		if _, err := io.ReadFull(p.r, frame); err != nil {
			return nil, fmt.Errorf("%w: record body: %v", ErrPcap, io.ErrUnexpectedEOF)
		}
		p.Stats.Records++
		pkt, err := p.extract(frame)
		switch {
		case err == nil:
		case errors.Is(err, errNotIP), errors.Is(err, errEtherShort):
			p.Stats.NonIP++
			continue
		case errors.Is(err, errTruncated), errors.Is(err, errJumbogram):
			p.Stats.Truncated++
			continue
		default:
			return nil, err
		}
		if !p.AnySize && len(pkt) > record.MaxPacketSize {
			p.Stats.Oversize++
			continue
		}
		if p.nano {
			frac /= 1000
		}
		p.LastTime = sec*1_000_000 + frac
		p.Stats.Packets++
		return append([]byte(nil), pkt...), nil
	}
}

// extract strips the link header and trims the IP packet to its declared
// length (dropping Ethernet padding).
func (p *PcapReader) extract(f []byte) ([]byte, error) {
	var ip []byte
	switch p.link {
	case LinkRaw, LinkIPv4, LinkIPv6, linkRawBSD1, linkRawBSD2:
		ip = f
	case LinkNull:
		if len(f) < 4 {
			return nil, errEtherShort
		}
		fam := binary.LittleEndian.Uint32(f[0:4])
		if fam > 0xffff {
			fam = binary.BigEndian.Uint32(f[0:4])
		}
		switch fam {
		case 2, 24, 28, 30: // AF_INET, and AF_INET6 on NetBSD/OpenBSD, FreeBSD, Darwin
		default:
			return nil, errNotIP
		}
		ip = f[4:]
	case LinkEthernet:
		if len(f) < 14 {
			return nil, errEtherShort
		}
		et := binary.BigEndian.Uint16(f[12:14])
		off := 14
		for tags := 0; (et == 0x8100 || et == 0x88a8) && tags < 2; tags++ {
			if len(f) < off+4 {
				return nil, errEtherShort
			}
			et = binary.BigEndian.Uint16(f[off+2 : off+4])
			off += 4
		}
		if et != 0x0800 && et != 0x86dd {
			return nil, errNotIP
		}
		ip = f[off:]
	case LinkSLL:
		if len(f) < 16 {
			return nil, errEtherShort
		}
		if et := binary.BigEndian.Uint16(f[14:16]); et != 0x0800 && et != 0x86dd {
			return nil, errNotIP
		}
		ip = f[16:]
	case LinkSLL2:
		if len(f) < 20 {
			return nil, errEtherShort
		}
		if et := binary.BigEndian.Uint16(f[0:2]); et != 0x0800 && et != 0x86dd {
			return nil, errNotIP
		}
		ip = f[20:]
	default:
		return nil, fmt.Errorf("%w: %d", ErrPcapLink, p.link)
	}
	n, err := ipLength(ip)
	if err != nil {
		return nil, err
	}
	return ip[:n], nil
}

// ipLength returns the declared length of the IP packet at the start of b.
func ipLength(b []byte) (int, error) {
	if len(b) < 1 {
		return 0, errTruncated
	}
	switch b[0] >> 4 {
	case 4:
		if len(b) < 20 {
			return 0, errTruncated
		}
		n := int(binary.BigEndian.Uint16(b[2:4]))
		ihl := int(b[0]&0x0f) * 4
		if ihl < 20 || n < ihl {
			return 0, errNotIP
		}
		if n > len(b) {
			return 0, errTruncated
		}
		return n, nil
	case 6:
		if len(b) < IPv6HeaderSize {
			return 0, errTruncated
		}
		pl := int(binary.BigEndian.Uint16(b[4:6]))
		if pl == 0 {
			return 0, errJumbogram // or a hop-by-hop jumbo payload; not batchable
		}
		n := IPv6HeaderSize + pl
		if n > len(b) {
			return 0, errTruncated
		}
		return n, nil
	}
	return 0, errNotIP
}

// PcapWriter writes a classic pcap (microsecond timestamps, little-endian)
// of any link type. It exists so tests and operators can make captures the reader
// accepts.
type PcapWriter struct {
	w io.Writer
}

// NewPcapWriter writes the global header for a capture of link type link.
func NewPcapWriter(w io.Writer, link uint32) (*PcapWriter, error) {
	var g [pcapGlobalHeaderSize]byte
	binary.LittleEndian.PutUint32(g[0:4], pcapMagicMicro)
	binary.LittleEndian.PutUint16(g[4:6], 2)
	binary.LittleEndian.PutUint16(g[6:8], 4)
	binary.LittleEndian.PutUint32(g[16:20], MaxPcapRecord)
	binary.LittleEndian.PutUint32(g[20:24], link)
	if _, err := w.Write(g[:]); err != nil {
		return nil, err
	}
	return &PcapWriter{w: w}, nil
}

// Write appends one record of frame bytes captured at unix microseconds ts,
// with origLen the frame's length on the wire (0 means len(frame)).
func (pw *PcapWriter) Write(ts int64, frame []byte, origLen int) error {
	if len(frame) > MaxPcapRecord {
		return fmt.Errorf("%w: frame of %d bytes", ErrPcap, len(frame))
	}
	if origLen == 0 {
		origLen = len(frame)
	}
	var h [pcapRecordHeaderSize]byte
	binary.LittleEndian.PutUint32(h[0:4], uint32(ts/1_000_000))
	binary.LittleEndian.PutUint32(h[4:8], uint32(ts%1_000_000))
	binary.LittleEndian.PutUint32(h[8:12], uint32(len(frame)))
	binary.LittleEndian.PutUint32(h[12:16], uint32(origLen))
	if _, err := pw.w.Write(h[:]); err != nil {
		return err
	}
	_, err := pw.w.Write(frame)
	return err
}
