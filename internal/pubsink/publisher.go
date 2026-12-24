package pubsink

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/fabric"
	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/stamp"
)

// fitSlack covers the batch record's fixed fields, the carrier transaction,
// the record lock and the BEEF framing in Fits' bound.
const fitSlack = 2048

// Encodings a send log names.
const (
	EncodingAtomic = "atomic" // BRC-95, with the sheet: the first batch on it and every SheetEvery-th
	EncodingV2     = "v2"     // BRC-96 V2, the sheet as a txid-only parent
)

// Publisher errors.
var (
	// ErrObject reports a batch whose object would not fit the plane's bound.
	ErrObject = errors.New("pubsink: object exceeds the plane's bound")
	// ErrWrite wraps a failed write of a submission record: nothing was
	// logged and the same Sent may be committed again.
	ErrWrite = errors.New("pubsink: submission write failed")
)

// Sent is one built batch.
type Sent struct {
	Entry      SendEntry
	Object     []byte // the BEEF object
	Submission []byte // the BRC-149 submission record
	Carrier    chainhash.Hash
}

// PubTag is the short publisher tag the logs carry: hex of the compressed
// key's bytes 1 to 8 (the parity byte skipped).
func PubTag(pub [33]byte) string { return hex.EncodeToString(pub[1:9]) }

// queueUs is how long a closed batch waited before Build; zero when the
// batch carries no close time.
func queueUs(b *Batch, now time.Time) int64 {
	if b.Closed.IsZero() {
		return 0
	}
	return max(0, now.Sub(b.Closed).Microseconds())
}

// Stamps hands a publisher its unused stamps, each once.
type Stamps interface {
	Next(ctx context.Context) (fabric.Stamp, error)
}

// PublisherConfig shapes a publisher.
type PublisherConfig struct {
	// Wallet signs the carriers; Identity is its identity key. Required.
	Wallet     wallet.Interface
	Originator string
	Identity   [33]byte
	// Topic is the one topic every submission names; the network is its
	// TopicID. Required, 1 to 64 bytes.
	Topic string
	// Network, when not zero, is the network the batch records name, and
	// Topic is then only the name the plane carries them under: a provable
	// topic name is longer than a submission may name.
	Network [32]byte
	// Stamps is the publisher's postage: sheets minted, mined and proven
	// elsewhere. The publisher never mints. Required.
	Stamps Stamps
	// Limit is the plane's object bound; zero means carrier.MaxObjectOpen.
	// An object is also held to stamp.MaxProof, which a router takes.
	Limit int
	// SeqStart is the first batch seq; zero means 1.
	SeqStart uint64
	// Seq, when set, numbers the batches in place of SeqStart and a count
	// of the publisher's own: a gateway that also sends on links shares
	// one, so a seq never repeats across them while it runs. A seq taken
	// for a batch that is not built is used up.
	Seq *atomic.Uint64
	// SheetEvery, when positive, also carries the sheet in every
	// SheetEvery-th batch on it, not only the first of this run, so a
	// router that missed the first recovers the sheet from a later one.
	SheetEvery int
	// Sheets, when set, receives every sheet the publisher spends from,
	// for serving by txid.
	Sheets *TreeStore
	// Now is the clock; nil means time.Now.
	Now func() time.Time
	// Log receives the send log; nil means no log. Host names this host in
	// its header; empty means os.Hostname.
	Log  io.Writer
	Host string
}

// Publisher builds one object per batch (fabric.Mint) and writes
// its submission record. It is not safe for concurrent use.
type Publisher struct {
	cfg     PublisherConfig
	network [32]byte
	pubTag  string
	seq     uint64
	shown   map[chainhash.Hash]bool
}

// NewPublisher checks cfg and writes the log header.
func NewPublisher(cfg PublisherConfig) (*Publisher, error) {
	switch {
	case cfg.Wallet == nil || cfg.Stamps == nil:
		return nil, fmt.Errorf("%w: a wallet and stamps are required", carrier.ErrParams)
	case len(cfg.Topic) < 1 || len(cfg.Topic) > objfmt.BEEFMaxTopicLen:
		return nil, fmt.Errorf("%w: topic %q", carrier.ErrParams, cfg.Topic)
	case cfg.SheetEvery < 0:
		return nil, fmt.Errorf("%w: sheet every %d batches", carrier.ErrParams, cfg.SheetEvery)
	}
	if cfg.Limit == 0 {
		cfg.Limit = carrier.MaxObjectOpen
	}
	if cfg.Limit < 64<<10 || cfg.Limit > carrier.MaxObjectAuthenticated {
		return nil, fmt.Errorf("%w: object limit %d", carrier.ErrParams, cfg.Limit)
	}
	cfg.Limit = min(cfg.Limit, stamp.MaxProof)
	if cfg.SeqStart == 0 {
		cfg.SeqStart = 1
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Host == "" {
		cfg.Host, _ = os.Hostname()
	}
	network := objfmt.TopicID(cfg.Topic)
	if cfg.Network != ([32]byte{}) {
		network = cfg.Network
	}
	p := &Publisher{cfg: cfg, network: network, pubTag: PubTag(cfg.Identity),
		seq: cfg.SeqStart, shown: map[chainhash.Hash]bool{}}
	if cfg.Log != nil {
		if err := writeHeader(cfg.Log, logKindSend, cfg.Host, cfg.Topic,
			"pub", p.pubTag, "limit", fmt.Sprint(cfg.Limit), "seq_start", fmt.Sprint(cfg.SeqStart),
			"tree_every", fmt.Sprint(cfg.SheetEvery), "record", "2",
			"start_us", fmt.Sprint(cfg.Now().UnixMicro())); err != nil {
			return nil, err
		}
	}
	return p, nil
}

// Fits reports whether a batch closed under pol fits the object bound once
// its sheet is known to routers. The first batch on a sheet also carries
// the sheet, whose size is known only when its stamp is taken: Build
// refuses that one with ErrObject if it does not fit.
func (p *Publisher) Fits(pol Policy) error {
	if err := pol.Validate(); err != nil {
		return err
	}
	if worst := pol.MaxBytes + 3*pol.MaxPackets + fitSlack; worst > p.cfg.Limit {
		return fmt.Errorf("%w: a full %d-packet batch of %d bytes may reach %d bytes, limit %d",
			ErrObject, pol.MaxPackets, pol.MaxBytes, worst, p.cfg.Limit)
	}
	return nil
}

// Hint says what to change when an object does not fit.
func (p *Publisher) Hint() string { return "lower -batch-bytes" }

// Trees is the number of sheets spent from so far.
func (p *Publisher) Trees() int { return len(p.shown) }

// LogPhase writes a phase line to the send log.
func (p *Publisher) LogPhase(e PhaseEntry) error {
	if p.cfg.Log == nil {
		return nil
	}
	_, err := io.WriteString(p.cfg.Log, e.line())
	return err
}

// Build turns a batch into an object and its submission record.
// It takes one stamp, which is used up whether or not the build succeeds,
// and one seq on success.
func (p *Publisher) Build(ctx context.Context, b *Batch) (*Sent, error) {
	return p.build(ctx, b, nil)
}

// SealFunc seals the packets body of one batch under suite 2. It draws the
// batch's seq itself and returns it with the key reference
// (seal.TopicSender.Seal): the publisher passes no seq in.
type SealFunc func(plain []byte) (seq uint64, keyRef, sealed []byte, err error)

// BuildSealed is Build for a batch sealed to the topic: the body is sealed
// by seal, and the record carries the seq and key reference seal returns.
// A body that is not sealed costs no stamp.
func (p *Publisher) BuildSealed(ctx context.Context, b *Batch, seal SealFunc) (*Sent, error) {
	if seal == nil {
		return nil, fmt.Errorf("%w: no sealer", carrier.ErrParams)
	}
	return p.build(ctx, b, seal)
}

func (p *Publisher) build(ctx context.Context, b *Batch, seal SealFunc) (*Sent, error) {
	if b == nil || len(b.Packets) == 0 {
		return nil, ErrBatcherEmpty
	}
	var rec *record.Batch
	if seal != nil {
		plain, err := record.EncodePackets(b.Packets, 0)
		if err != nil {
			return nil, err
		}
		seq, ref, body, err := seal(plain)
		if err != nil {
			return nil, err
		}
		rec = &record.Batch{Publisher: p.cfg.Identity, Network: p.network, Seq: seq,
			Type: record.TypeIPPackets, Suite: record.SuiteTopic, KeyRef: ref, Body: body}
	}
	st, err := p.cfg.Stamps.Next(ctx)
	if err != nil {
		return nil, err
	}
	sheet := *st.Sheet.TxID()
	first := !p.shown[sheet]
	withSheet := first || (p.cfg.SheetEvery > 0 && int(st.Vout)%p.cfg.SheetEvery == 0)
	now := p.cfg.Now()
	created := uint64(now.UnixMicro()) //nolint:gosec // a clock after 1970
	var obj []byte
	var id chainhash.Hash
	if rec != nil {
		p.seq, rec.Created = rec.Seq, created
		obj, id, err = fabric.MintRecord(ctx, p.cfg.Wallet, p.cfg.Originator, st, rec, withSheet)
	} else {
		if p.cfg.Seq != nil {
			p.seq = p.cfg.Seq.Add(1)
		}
		obj, id, err = fabric.Mint(ctx, p.cfg.Wallet, p.cfg.Originator, p.cfg.Identity, st, p.network, p.seq, created, b.Packets, withSheet)
	}
	if errors.Is(err, fabric.ErrSize) {
		return nil, fmt.Errorf("%w: %w", ErrObject, err)
	}
	if err != nil {
		return nil, err
	}
	enc := EncodingV2
	if withSheet {
		enc = EncodingAtomic
	}
	if len(obj) > p.cfg.Limit {
		return nil, fmt.Errorf("%w: %s object of %d bytes, limit %d", ErrObject, enc, len(obj), p.cfg.Limit)
	}
	sub, err := carrier.Submission(p.cfg.Topic, obj, p.cfg.Limit)
	if err != nil {
		return nil, err
	}
	if first {
		if p.cfg.Sheets != nil {
			if err := p.cfg.Sheets.Add(st.Sheet); err != nil {
				return nil, err
			}
		}
		p.shown[sheet] = true
	}
	s := &Sent{Object: obj, Submission: sub, Carrier: id, Entry: SendEntry{
		Pub: p.pubTag, Seq: p.seq, CreatedUs: created, Packets: len(b.Packets), PacketBytes: b.Bytes,
		ObjectBytes: len(obj), RecordBytes: len(sub), Encoding: enc,
		WindowUs: b.Window().Microseconds(), QueueUs: queueUs(b, now), Trip: b.Trip.String(),
		ContentID: objfmt.ContentID(sub), Tree: sheet.String()[:16], Vout: st.Vout, MaxPackets: b.MaxPackets,
	}}
	p.seq++
	if !b.Source.IsZero() {
		s.Entry.SourceUs = max(0, now.Sub(b.Source).Microseconds())
	}
	if s.Entry.PacketBytes == 0 {
		for _, pk := range b.Packets {
			s.Entry.PacketBytes += len(pk)
		}
	}
	return s, nil
}

// Commit writes s's submission record to w in one Write and, on success,
// logs the send line. A failed write (ErrWrite) logs nothing; the caller
// may Commit the same Sent again on a fresh connection.
func (p *Publisher) Commit(_ context.Context, w io.Writer, s *Sent) error {
	if _, err := w.Write(s.Submission); err != nil {
		return fmt.Errorf("%w: %w", ErrWrite, err)
	}
	if p.cfg.Log != nil {
		if _, err := io.WriteString(p.cfg.Log, s.Entry.line()); err != nil {
			return fmt.Errorf("pubsink: send log: %w", err)
		}
	}
	return nil
}
