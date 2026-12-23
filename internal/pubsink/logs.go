package pubsink

import (
	"fmt"
	"io"
	"strings"
)

// The send log is line-oriented text: a '#' header line naming the log kind
// and the host that wrote it, then one "send" line per batch and one "phase"
// line per publisher phase with its offered and achieved rate, each a list
// of key=value fields with no spaces in any value. It is meant to be read
// by a person with grep.

// Log kind and line verbs.
const (
	logKindSend = "bgw-send"
	logVersion  = "v1"
	verbSend    = "send"
	verbPhase   = "phase"
)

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
	Tree        string   // sheet txid prefix
	Vout        uint32   // stamp spent
	MaxPackets  int      // the phase's configured maxPackets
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
