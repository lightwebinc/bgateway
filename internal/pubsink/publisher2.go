package pubsink

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/wallet"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/fabric"
	"github.com/lightwebinc/bgateway/internal/stamp"
)

// Stamps hands a version 2 publisher its unused stamps, each once.
type Stamps interface {
	Next(ctx context.Context) (fabric.Stamp, error)
}

// Publisher2Config shapes a version 2 publisher.
type Publisher2Config struct {
	// Wallet signs the carriers; Identity is its identity key. Required.
	Wallet     wallet.Interface
	Originator string
	Identity   [33]byte
	// Topic is the one topic every submission names; the network is its
	// TopicID. Required, 1 to 64 bytes.
	Topic string
	// Stamps is the publisher's postage: sheets minted, mined and proven
	// elsewhere. The publisher never mints. Required.
	Stamps Stamps
	// Limit is the plane's object bound; zero means carrier.MaxObjectOpen.
	// An object is also held to stamp.MaxProof, which a router takes.
	Limit int
	// SeqStart is the first batch seq; zero means 1.
	SeqStart uint64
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

// Publisher2 builds one version 2 object per batch (fabric.Mint) and writes
// its submission record. It is not safe for concurrent use.
type Publisher2 struct {
	cfg     Publisher2Config
	network [32]byte
	pubTag  string
	seq     uint64
	shown   map[chainhash.Hash]bool
}

// NewPublisher2 checks cfg and writes the log header.
func NewPublisher2(cfg Publisher2Config) (*Publisher2, error) {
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
	p := &Publisher2{cfg: cfg, network: objfmt.TopicID(cfg.Topic), pubTag: PubTag(cfg.Identity),
		seq: cfg.SeqStart, shown: map[chainhash.Hash]bool{}}
	if cfg.Log != nil {
		if err := writeHeader(cfg.Log, logKindSend, cfg.Host, cfg.Topic,
			"pub", p.pubTag, "tree_outputs", "-", "bump_depth", "-", "limit", fmt.Sprint(cfg.Limit),
			"seed", "0", "seq_start", fmt.Sprint(cfg.SeqStart),
			"tree_every", fmt.Sprint(cfg.SheetEvery), "chain", "real", "record", "2",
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
func (p *Publisher2) Fits(pol Policy) error {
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
func (p *Publisher2) Hint() string { return "lower -batch-bytes" }

// Trees is the number of sheets spent from so far.
func (p *Publisher2) Trees() int { return len(p.shown) }

// LogPhase writes a phase line to the send log.
func (p *Publisher2) LogPhase(e PhaseEntry) error {
	if p.cfg.Log == nil {
		return nil
	}
	_, err := io.WriteString(p.cfg.Log, e.line())
	return err
}

// Build turns a batch into a version 2 object and its submission record.
// It takes one stamp, which is used up whether or not the build succeeds,
// and one seq on success.
func (p *Publisher2) Build(ctx context.Context, b *Batch) (*Sent, error) {
	if b == nil || len(b.Packets) == 0 {
		return nil, ErrBatcherEmpty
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
	obj, id, err := fabric.Mint(ctx, p.cfg.Wallet, p.cfg.Originator, p.cfg.Identity, st, p.network, p.seq, created, b.Packets, withSheet)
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
func (p *Publisher2) Commit(_ context.Context, w io.Writer, s *Sent) error {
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
