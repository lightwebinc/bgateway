package pubsink

import (
	"bufio"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// The send and receive logs are line-oriented text: a '#' header line naming
// the log kind and the host that wrote it, then one "send" or "recv" line per
// batch (or "recv_err" per object the sink could not read, and one "phase"
// line per publisher phase with its offered and achieved rate), each a list of
// key=value fields with no spaces in any value. They are meant to be read by
// Join and by a person with grep.

// Log kinds and line verbs.
const (
	logKindSend = "bgw-send"
	logKindRecv = "bgw-recv"
	logVersion  = "v1"
	verbSend    = "send"
	verbRecv    = "recv"
	verbRecvErr = "recv_err"
	verbPhase   = "phase"
	maxLogLine  = 4096
)

// ErrLog reports a log line Join cannot read.
var ErrLog = errors.New("pubsink: malformed log")

// Header is a log's header line.
type Header struct {
	Kind   string // bgw-send or bgw-recv
	Host   string
	Topic  string
	Fields map[string]string
}

// SendEntry is one batch as the publisher wrote it.
type SendEntry struct {
	Pub         string   // hex of publisher key bytes 1 to 8 (after the parity byte)
	Seq         uint64   // the batch record's seq
	CreatedUs   uint64   // the batch record's created (publisher clock)
	Packets     int      // packets in the batch
	PacketBytes int      // sum of packet lengths
	ObjectBytes int      // BEEF object bytes
	RecordBytes int      // BRC-149 submission record bytes (what went on the wire)
	Encoding    string   // atomic or v2
	WindowUs    int64    // how long the batch's oldest packet waited in the batcher
	QueueUs     int64    // how long the closed batch waited for Build (publisher backlog)
	Trip        string   // what closed the batch
	ContentID   [32]byte // SHA-256d of the submission record
	Tree        string   // tree txid prefix
	Vout        uint32   // tree output spent
	MaxPackets  int      // the phase's configured maxPackets (0 in logs that predate it)
	SourceUs    int64    // created minus when the batch's oldest packet was generated (0 when unknown)
}

// PhaseEntry is one publisher phase: what rate was offered and what the
// source actually achieved (a publisher that cannot keep up falls behind
// the offered rate).
type PhaseEntry struct {
	MaxPackets  int
	OfferedPPS  float64 // 0 means as fast as possible
	Packets     int     // packets generated
	ElapsedUs   int64   // first to last packet generated
	AchievedPPS float64
	MaxLagUs    int64 // the most any packet was generated behind its offered schedule
}

// RecvEntry is one object as the sink read it.
type RecvEntry struct {
	Pub          string
	Seq          uint64
	CreatedUs    uint64
	ArrivalUs    uint64 // sink clock, when the whole delivery record was read
	Packets      int
	PacketBytes  int
	ObjectBytes  int
	PayloadBytes int // delivery record payload (the submission record verbatim)
	Encoding     string
	ContentID    [32]byte // SHA-256d of the delivered payload
	TopicOK      bool     // the delivered TopicID is an expected topic and the record's topic hashes to it
	Verify       string   // ok, fail or skip
	VerifyReason string   // on fail: tree_miss, park_full, encoding, carrier_proven, proof, script, unproven, shape, other
	VerifyNs     int64
	Conn         int
	// ParkedUs is how long a parking verifier held the object for its tree
	// (0: never parked). Logs that predate it carry none.
	ParkedUs int64
}

// RecvErr is one object the sink could not turn into a batch.
type RecvErr struct {
	ArrivalUs    uint64
	PayloadBytes int
	ContentID    [32]byte
	Reason       string
}

func writeHeader(w io.Writer, kind, host, topic string, extra ...string) error {
	line := fmt.Sprintf("# %s %s host=%s topic=%s", kind, logVersion, clean(host), clean(topic))
	for i := 0; i+1 < len(extra); i += 2 {
		line += " " + extra[i] + "=" + clean(extra[i+1])
	}
	_, err := io.WriteString(w, line+"\n")
	return err
}

// clean makes a value safe for a key=value field: no whitespace, no '=',
// bounded length.
func clean(s string) string {
	if s == "" {
		return "-"
	}
	s = strings.Map(func(r rune) rune {
		if r <= ' ' || r == '=' || r == 0x7f {
			return '_'
		}
		return r
	}, s)
	if len(s) > 200 {
		s = s[:200]
	}
	return s
}

func (e *SendEntry) line() string {
	return fmt.Sprintf("%s pub=%s seq=%d created_us=%d packets=%d packet_bytes=%d object_bytes=%d record_bytes=%d encoding=%s window_us=%d queue_us=%d trip=%s content_id=%x tree=%s vout=%d max_packets=%d source_us=%d\n",
		verbSend, e.Pub, e.Seq, e.CreatedUs, e.Packets, e.PacketBytes, e.ObjectBytes, e.RecordBytes, e.Encoding, e.WindowUs, e.QueueUs, e.Trip, e.ContentID, e.Tree, e.Vout, e.MaxPackets, e.SourceUs)
}

func (e *PhaseEntry) line() string {
	return fmt.Sprintf("%s max_packets=%d offered_pps=%.1f packets=%d elapsed_us=%d achieved_pps=%.1f max_lag_us=%d\n",
		verbPhase, e.MaxPackets, e.OfferedPPS, e.Packets, e.ElapsedUs, e.AchievedPPS, e.MaxLagUs)
}

func (e *RecvEntry) line() string {
	ok := 0
	if e.TopicOK {
		ok = 1
	}
	return fmt.Sprintf("%s pub=%s seq=%d created_us=%d arrival_us=%d packets=%d packet_bytes=%d object_bytes=%d payload_bytes=%d encoding=%s content_id=%x topic_ok=%d verify=%s verify_reason=%s verify_ns=%d conn=%d parked_us=%d\n",
		verbRecv, e.Pub, e.Seq, e.CreatedUs, e.ArrivalUs, e.Packets, e.PacketBytes, e.ObjectBytes, e.PayloadBytes, e.Encoding, e.ContentID, ok, e.Verify, clean(e.VerifyReason), e.VerifyNs, e.Conn, e.ParkedUs)
}

func (e *RecvErr) line() string {
	return fmt.Sprintf("%s arrival_us=%d payload_bytes=%d content_id=%x reason=%s\n",
		verbRecvErr, e.ArrivalUs, e.PayloadBytes, e.ContentID, clean(e.Reason))
}

// Logs is a parsed log file (or several concatenated).
type Logs struct {
	Headers []Header
	Sends   []SendEntry
	Recvs   []RecvEntry
	Errs    []RecvErr
	Phases  []PhaseEntry
}

// ParseLogs reads send and receive log lines from r. Lines longer than 4 KiB
// are refused; blank lines are skipped.
func ParseLogs(r io.Reader) (*Logs, error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, maxLogLine), maxLogLine)
	out := &Logs{}
	n := 0
	for sc.Scan() {
		n++
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "#") {
			if h, ok := parseHeader(line); ok {
				out.Headers = append(out.Headers, h)
			}
			continue
		}
		verb, rest, _ := strings.Cut(line, " ")
		f, err := fields(rest)
		if err != nil {
			return nil, fmt.Errorf("%w: line %d: %v", ErrLog, n, err)
		}
		switch verb {
		case verbSend:
			e, err := f.send()
			if err != nil {
				return nil, fmt.Errorf("%w: line %d: %v", ErrLog, n, err)
			}
			out.Sends = append(out.Sends, e)
		case verbRecv:
			e, err := f.recv()
			if err != nil {
				return nil, fmt.Errorf("%w: line %d: %v", ErrLog, n, err)
			}
			out.Recvs = append(out.Recvs, e)
		case verbRecvErr:
			e, err := f.recvErr()
			if err != nil {
				return nil, fmt.Errorf("%w: line %d: %v", ErrLog, n, err)
			}
			out.Errs = append(out.Errs, e)
		case verbPhase:
			e, err := f.phase()
			if err != nil {
				return nil, fmt.Errorf("%w: line %d: %v", ErrLog, n, err)
			}
			out.Phases = append(out.Phases, e)
		default:
			// Other verbs (a later log version) are skipped.
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrLog, err)
	}
	return out, nil
}

func parseHeader(line string) (Header, bool) {
	parts := strings.Fields(strings.TrimPrefix(line, "#"))
	if len(parts) < 2 || (parts[0] != logKindSend && parts[0] != logKindRecv) {
		return Header{}, false
	}
	h := Header{Kind: parts[0], Fields: map[string]string{}}
	for _, p := range parts[2:] {
		if k, v, ok := strings.Cut(p, "="); ok {
			h.Fields[k] = v
		}
	}
	h.Host, h.Topic = h.Fields["host"], h.Fields["topic"]
	return h, true
}

type kv map[string]string

func fields(s string) (kv, error) {
	out := kv{}
	for _, p := range strings.Fields(s) {
		k, v, ok := strings.Cut(p, "=")
		if !ok {
			return nil, fmt.Errorf("field %q has no value", p)
		}
		out[k] = v
	}
	return out, nil
}

func (f kv) u64(k string) (uint64, error) {
	v, ok := f[k]
	if !ok {
		return 0, fmt.Errorf("missing %s", k)
	}
	return strconv.ParseUint(v, 10, 64)
}

func (f kv) i64(k string) (int64, error) {
	v, ok := f[k]
	if !ok {
		return 0, fmt.Errorf("missing %s", k)
	}
	return strconv.ParseInt(v, 10, 64)
}

func (f kv) int(k string) (int, error) {
	v, err := f.i64(k)
	if err != nil {
		return 0, err
	}
	if v < 0 || v > 1<<40 {
		return 0, fmt.Errorf("%s out of range", k)
	}
	return int(v), nil
}

func (f kv) cid(k string) ([32]byte, error) {
	var out [32]byte
	v, ok := f[k]
	if !ok {
		return out, fmt.Errorf("missing %s", k)
	}
	if len(v) != 64 {
		return out, fmt.Errorf("%s is not 64 hex digits", k)
	}
	_, err := hex.Decode(out[:], []byte(v))
	return out, err
}

func (f kv) send() (SendEntry, error) {
	var e SendEntry
	var err error
	e.Pub, e.Encoding, e.Trip, e.Tree = f["pub"], f["encoding"], f["trip"], f["tree"]
	errs := []error{}
	get := func(dst *uint64, k string) {
		v, err := f.u64(k)
		errs = append(errs, err)
		*dst = v
	}
	geti := func(dst *int, k string) {
		v, err := f.int(k)
		errs = append(errs, err)
		*dst = v
	}
	get(&e.Seq, "seq")
	get(&e.CreatedUs, "created_us")
	geti(&e.Packets, "packets")
	geti(&e.PacketBytes, "packet_bytes")
	geti(&e.ObjectBytes, "object_bytes")
	geti(&e.RecordBytes, "record_bytes")
	e.WindowUs, err = f.i64("window_us")
	errs = append(errs, err)
	e.QueueUs, err = f.i64("queue_us")
	errs = append(errs, err)
	var vout uint64
	get(&vout, "vout")
	e.Vout = uint32(vout)
	e.ContentID, err = f.cid("content_id")
	errs = append(errs, err)
	// Fields a later harness added: optional, so older logs still join.
	if _, ok := f["max_packets"]; ok {
		geti(&e.MaxPackets, "max_packets")
	}
	if _, ok := f["source_us"]; ok {
		e.SourceUs, err = f.i64("source_us")
		errs = append(errs, err)
	}
	return e, errors.Join(errs...)
}

func (f kv) f64(k string) (float64, error) {
	v, ok := f[k]
	if !ok {
		return 0, fmt.Errorf("missing %s", k)
	}
	x, err := strconv.ParseFloat(v, 64)
	if err == nil && (x < 0 || x != x || x > 1e12) {
		err = fmt.Errorf("%s out of range", k)
	}
	return x, err
}

func (f kv) phase() (PhaseEntry, error) {
	var e PhaseEntry
	var err error
	errs := []error{}
	e.MaxPackets, err = f.int("max_packets")
	errs = append(errs, err)
	e.OfferedPPS, err = f.f64("offered_pps")
	errs = append(errs, err)
	e.Packets, err = f.int("packets")
	errs = append(errs, err)
	e.ElapsedUs, err = f.i64("elapsed_us")
	errs = append(errs, err)
	e.AchievedPPS, err = f.f64("achieved_pps")
	errs = append(errs, err)
	if _, ok := f["max_lag_us"]; ok {
		e.MaxLagUs, err = f.i64("max_lag_us")
		errs = append(errs, err)
	}
	return e, errors.Join(errs...)
}

func (f kv) recv() (RecvEntry, error) {
	var e RecvEntry
	var err error
	e.Pub, e.Encoding, e.Verify = f["pub"], f["encoding"], f["verify"]
	if r := f["verify_reason"]; r != "-" {
		e.VerifyReason = r
	}
	errs := []error{}
	get := func(dst *uint64, k string) {
		v, err := f.u64(k)
		errs = append(errs, err)
		*dst = v
	}
	geti := func(dst *int, k string) {
		v, err := f.int(k)
		errs = append(errs, err)
		*dst = v
	}
	get(&e.Seq, "seq")
	get(&e.CreatedUs, "created_us")
	get(&e.ArrivalUs, "arrival_us")
	geti(&e.Packets, "packets")
	geti(&e.PacketBytes, "packet_bytes")
	geti(&e.ObjectBytes, "object_bytes")
	geti(&e.PayloadBytes, "payload_bytes")
	geti(&e.Conn, "conn")
	e.TopicOK = f["topic_ok"] == "1"
	e.VerifyNs, err = f.i64("verify_ns")
	errs = append(errs, err)
	e.ContentID, err = f.cid("content_id")
	errs = append(errs, err)
	// A field a later harness added: optional, so older logs still join.
	if _, ok := f["parked_us"]; ok {
		e.ParkedUs, err = f.i64("parked_us")
		errs = append(errs, err)
		if e.ParkedUs < 0 {
			errs = append(errs, errors.New("parked_us out of range"))
		}
	}
	return e, errors.Join(errs...)
}

func (f kv) recvErr() (RecvErr, error) {
	var e RecvErr
	var err error
	errs := []error{}
	e.ArrivalUs, err = f.u64("arrival_us")
	errs = append(errs, err)
	e.PayloadBytes, err = f.int("payload_bytes")
	errs = append(errs, err)
	e.ContentID, err = f.cid("content_id")
	errs = append(errs, err)
	e.Reason = f["reason"]
	return e, errors.Join(errs...)
}
