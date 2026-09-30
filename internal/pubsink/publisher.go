package pubsink

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/record"
)

// Publisher defaults.
const (
	DefaultTreeOutputs = 256
	// MaxLabTreeOutputs bounds M for lab trees. It does not by itself keep a
	// tree's first batch (Atomic BEEF, which carries the whole tree) inside
	// the object bound: a tree costs about 50 bytes per output, so past about
	// 1024 outputs a full batch no longer fits the 1 MiB open bound. Fits
	// checks a policy against the actual tree; call it at startup.
	MaxLabTreeOutputs = 4096
	// fitSlack covers the batch record's fixed fields, the carrier
	// transaction, the record lock and the BEEF framing in Fits' bound.
	fitSlack = 2048
)

// Encodings a send log names.
const (
	EncodingAtomic = "atomic" // BRC-95, the first batch of a tree (and every TreeEvery-th)
	EncodingV2     = "v2"     // BRC-96 V2, tree as a txid-only parent
	EncodingV1     = "beef"   // BRC-62 (the publisher never sends it; a sink may see it)
)

// Publisher errors.
var (
	// ErrObject reports a batch whose object would not fit the plane's bound.
	ErrObject = errors.New("pubsink: object exceeds the plane's bound")
	// ErrWrite wraps a failed write of a submission record: nothing was
	// logged and the same Sent may be committed again.
	ErrWrite = errors.New("pubsink: submission write failed")
)

// PublisherConfig shapes a Publisher.
type PublisherConfig struct {
	// Identity is the publisher's identity key. Required.
	Identity *ec.PrivateKey
	// Topic is the one topic every submission names. Required, 1 to 64 bytes.
	Topic string
	// Mode is the batch record's mode; zero means strip-and-emit (ruling G2).
	Mode record.Mode
	// Chain is the lab chain the funding trees are mined on. Required. Its
	// Depth is the synthetic BUMP depth.
	Chain *lab.Chain
	// TreeOutputs is M per tree; zero means DefaultTreeOutputs.
	TreeOutputs int
	// Limit is the object bound; zero means carrier.MaxObjectOpen.
	Limit int
	// SeqStart is the first batch seq; zero means 1.
	SeqStart uint64
	// Now is the clock; nil means time.Now.
	Now func() time.Time
	// Salt is the salt source; nil means crypto/rand.
	Salt io.Reader
	// Log receives the send log; nil means no log.
	Log io.Writer
	// Host names this host in the log header; empty means os.Hostname.
	Host string
	// Seed makes this run's lab funding unique: the funder key is derived
	// from the identity and Seed, so two runs with different seeds never
	// mint the same tree (and never spend the same outpoint twice, which a
	// router refuses as a postage double spend). Zero means crypto/rand.
	// The send log header records it.
	Seed uint64
	// TreeEvery, when positive, also carries the tree (Atomic BEEF) in
	// every TreeEvery-th batch of a tree, not only its first, so a router
	// that missed the first batch recovers the tree from a later one. Zero
	// means the first batch only.
	TreeEvery int
	// Trees, when set, receives every tree the publisher mints, for serving
	// by txid (bgw-pub -tree-listen).
	Trees *TreeStore
	// Signer, when set, signs the trees and carriers in place of a
	// FlowSigner over Identity, which must then be nil: a wallet holding the
	// identity key (bgw-pub's real-chain mode signs through its home's
	// embedded wallet, which never hands the key out).
	Signer carrier.Signer
	// Source, when set, supplies the funding trees in place of Chain, which
	// must then be nil: trees minted, mined and proven elsewhere (a real
	// chain). The publisher never mints then.
	Source TreeSource
	// CertifiedSource rewrites every packet's IPv6 source address to the
	// certified address of the tree its batch spends (a SourceTree's
	// Certified), so a router's certified inner_src rule, which binds an
	// address to the batch's own funding tree, sees the address that tree
	// registers. Each packet must be IPv6 carrying UDP directly (as the
	// synthetic source makes them); its UDP checksum is recomputed. Needs
	// Source.
	CertifiedSource bool
}

// SourceTree is a funding tree a TreeSource supplies.
type SourceTree struct {
	// Tx is the tree, carrying its proof (Tx.MerklePath).
	Tx *transaction.Transaction
	// M is its funding outputs, and Next the first one not yet spent.
	M, Next int
	// Height is the block that mined it.
	Height uint32
	// Certified is the certified address its registration output makes (the
	// zero Addr when it has none).
	Certified netip.Addr
}

// TreeSource supplies a Publisher's funding trees when they are not minted
// on a lab chain.
type TreeSource interface {
	// NextTree returns a tree with outputs left that it has not returned
	// before to this publisher, or an error when none is left.
	NextTree(ctx context.Context) (*SourceTree, error)
	// Use is called before the carrier spending output vout of tree txid is
	// built, and an error stops that batch: it is how a source keeps an
	// output from being spent twice across runs.
	Use(txid chainhash.Hash, vout int) error
}

type treeState struct {
	tx    *transaction.Transaction
	id    chainhash.Hash
	m     int
	next  int
	txid  string
	first bool       // the next batch is the tree's first
	addr  netip.Addr // the tree's certified address (source trees only)
}

// Publisher builds one carrier per batch and writes its submission record.
// It is not safe for concurrent use.
type Publisher struct {
	cfg      PublisherConfig
	signer   carrier.Signer
	funder   *ec.PrivateKey
	pub      [33]byte
	pubTag   string
	cur      *treeState
	spare    *treeState
	lowWater int
	seq      uint64
	trees    int
}

// Sent is one built batch.
type Sent struct {
	Entry      SendEntry
	Object     []byte // the BEEF object
	Submission []byte // the BRC-149 submission record
	Carrier    chainhash.Hash
}

// NewPublisher checks cfg, mints the first tree, and writes the log header.
func NewPublisher(ctx context.Context, cfg PublisherConfig) (*Publisher, error) {
	if (cfg.Identity == nil) == (cfg.Signer == nil) {
		return nil, fmt.Errorf("%w: exactly one of identity and signer is required", carrier.ErrParams)
	}
	if (cfg.Chain == nil) == (cfg.Source == nil) {
		return nil, fmt.Errorf("%w: exactly one of chain and tree source is required", carrier.ErrParams)
	}
	if cfg.CertifiedSource && cfg.Source == nil {
		return nil, fmt.Errorf("%w: a certified source address needs a tree source", carrier.ErrParams)
	}
	if len(cfg.Topic) < 1 || len(cfg.Topic) > objfmt.BEEFMaxTopicLen {
		return nil, fmt.Errorf("%w: topic %q", carrier.ErrParams, cfg.Topic)
	}
	if cfg.Mode == 0 {
		cfg.Mode = record.ModeStripEmit
	}
	if cfg.TreeOutputs == 0 {
		cfg.TreeOutputs = DefaultTreeOutputs
	}
	if cfg.TreeOutputs < 1 || cfg.TreeOutputs > MaxLabTreeOutputs {
		return nil, fmt.Errorf("%w: %d tree outputs (1 to %d)", carrier.ErrParams, cfg.TreeOutputs, MaxLabTreeOutputs)
	}
	if cfg.Limit == 0 {
		cfg.Limit = carrier.MaxObjectOpen
	}
	if cfg.Limit < 64<<10 || cfg.Limit > carrier.MaxObjectAuthenticated {
		return nil, fmt.Errorf("%w: object limit %d", carrier.ErrParams, cfg.Limit)
	}
	if cfg.SeqStart == 0 {
		cfg.SeqStart = 1
	}
	if cfg.TreeEvery < 0 {
		return nil, fmt.Errorf("%w: tree every %d batches", carrier.ErrParams, cfg.TreeEvery)
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Salt == nil {
		cfg.Salt = rand.Reader
	}
	if cfg.Host == "" {
		cfg.Host, _ = os.Hostname()
	}
	for cfg.Seed == 0 {
		var b [8]byte
		if _, err := io.ReadFull(rand.Reader, b[:]); err != nil {
			return nil, fmt.Errorf("pubsink: seed: %w", err)
		}
		cfg.Seed = binary.BigEndian.Uint64(b[:])
	}
	p := &Publisher{
		cfg:      cfg,
		signer:   cfg.Signer,
		seq:      cfg.SeqStart,
		lowWater: max(1, cfg.TreeOutputs/4),
	}
	var identity *ec.PublicKey
	if cfg.Identity != nil {
		signer, err := carrier.NewFlowSigner(cfg.Identity)
		if err != nil {
			return nil, err
		}
		p.signer = signer
		identity = cfg.Identity.PubKey()
	} else {
		id, err := carrier.IdentityKey(ctx, cfg.Signer)
		if err != nil {
			return nil, err
		}
		identity = id
	}
	if cfg.Chain != nil {
		p.funder = lab.Key(fmt.Sprintf("bgateway pubsink lab funder %x seed %d", identity.Compressed(), cfg.Seed))
	}
	copy(p.pub[:], identity.Compressed())
	p.pubTag = PubTag(p.pub)
	if cfg.Log != nil {
		chain, depth, outputs := "lab", "-", fmt.Sprint(cfg.TreeOutputs)
		if cfg.Chain != nil {
			depth = fmt.Sprint(cfg.Chain.Depth)
		} else {
			chain, outputs = "real", "-"
		}
		if err := writeHeader(cfg.Log, logKindSend, cfg.Host, cfg.Topic,
			"pub", p.pubTag, "tree_outputs", outputs,
			"bump_depth", depth, "limit", fmt.Sprint(cfg.Limit),
			"seed", fmt.Sprint(cfg.Seed), "seq_start", fmt.Sprint(cfg.SeqStart),
			"tree_every", fmt.Sprint(cfg.TreeEvery), "chain", chain,
			"start_us", fmt.Sprint(cfg.Now().UnixMicro())); err != nil {
			return nil, err
		}
	}
	var err error
	if p.cur, err = p.mint(ctx); err != nil {
		return nil, err
	}
	return p, nil
}

// PubTag is the short publisher tag the logs carry: hex of the compressed
// key's bytes 1 to 8 (the parity byte skipped).
func PubTag(pub [33]byte) string { return hex.EncodeToString(pub[1:9]) }

// Seed is the run seed the lab funding derives from.
func (p *Publisher) Seed() uint64 { return p.cfg.Seed }

// Fits reports whether a batch closed under pol always fits the object
// bound, including a tree's first batch (Atomic BEEF carrying the tree and
// its BUMP). It returns an error wrapping ErrObject when the worst case
// (MaxBytes of packets, MaxPackets length prefixes) could pass the bound,
// so a bad flag combination is refused before a run instead of mid-run.
func (p *Publisher) Fits(pol Policy) error {
	if err := pol.Validate(); err != nil {
		return err
	}
	worst := p.WorstObject(pol)
	if worst > p.cfg.Limit {
		return fmt.Errorf("%w: a full %d-packet batch of %d bytes on a %d-output tree may reach %d bytes, limit %d",
			ErrObject, pol.MaxPackets, pol.MaxBytes, p.cfg.TreeOutputs, worst, p.cfg.Limit)
	}
	return nil
}

// WorstObject bounds the object a batch under pol can make: the tree and its
// BUMP (a tree's first batch carries both), the packets, a length prefix of
// up to 3 bytes per packet, and a fixed slack for the record's other fields,
// the carrier and the BEEF framing.
func (p *Publisher) WorstObject(pol Policy) int {
	tree := len(p.cur.tx.Bytes())
	if p.cur.tx.MerklePath != nil {
		tree += len(p.cur.tx.MerklePath.Bytes())
	}
	return tree + pol.MaxBytes + 3*pol.MaxPackets + fitSlack
}

// LogPhase writes a phase line (offered and achieved rate) to the send log.
func (p *Publisher) LogPhase(e PhaseEntry) error {
	if p.cfg.Log == nil {
		return nil
	}
	_, err := io.WriteString(p.cfg.Log, e.line())
	return err
}

// Trees is the number of trees minted so far.
func (p *Publisher) Trees() int { return p.trees }

// NextSeq is the seq the next batch will carry.
func (p *Publisher) NextSeq() uint64 { return p.seq }

// mint funds, builds and mines one tree on the lab chain, or takes the next
// tree from the tree source.
func (p *Publisher) mint(ctx context.Context) (*treeState, error) {
	if p.cfg.Source != nil {
		return p.fromSource(ctx)
	}
	m := p.cfg.TreeOutputs
	src, unlock, err := p.cfg.Chain.Fund(p.funder, uint64(m)+1)
	if err != nil {
		return nil, fmt.Errorf("pubsink: fund tree: %w", err)
	}
	tree, err := carrier.BuildTree(ctx, p.signer, carrier.TreeParams{Outputs: m, Satoshis: 1},
		carrier.Funding{Source: src, Vout: 0, Unlocker: unlock})
	if err != nil {
		return nil, err
	}
	_, height, err := p.cfg.Chain.Mine(tree)
	if err != nil {
		return nil, fmt.Errorf("pubsink: mine tree: %w", err)
	}
	p.trees++
	if p.cfg.Trees != nil {
		if err := p.cfg.Trees.Add(tree); err != nil {
			return nil, fmt.Errorf("pubsink: serve tree: %w", err)
		}
	}
	t := &treeState{tx: tree, id: *tree.TxID(), m: m, first: true}
	t.txid = t.id.String()
	if p.cfg.Log != nil {
		// A comment line: the full txid, so runs can be checked for a reused
		// outpoint (send lines carry a 16-digit prefix).
		if _, err := fmt.Fprintf(p.cfg.Log, "# bgw-tree txid=%s outputs=%d height=%d seed=%d\n", t.txid, m, height, p.cfg.Seed); err != nil {
			return nil, fmt.Errorf("pubsink: send log: %w", err)
		}
	}
	return t, nil
}

// fromSource takes the next tree from the tree source. The tree must be a
// funding tree under this publisher's flow key, carrying its proof, with
// outputs left.
func (p *Publisher) fromSource(ctx context.Context) (*treeState, error) {
	st, err := p.cfg.Source.NextTree(ctx)
	if err != nil {
		return nil, fmt.Errorf("pubsink: next tree: %w", err)
	}
	if st == nil || st.Tx == nil || st.Tx.MerklePath == nil {
		return nil, fmt.Errorf("%w: the tree source gave a tree without its proof", carrier.ErrParams)
	}
	sh, err := carrier.ReadTree(st.Tx)
	if err != nil {
		return nil, fmt.Errorf("pubsink: source tree: %w", err)
	}
	if st.M < 1 || st.M > sh.M || st.Next < 0 || st.Next >= st.M {
		return nil, fmt.Errorf("%w: source tree of %d funding outputs offered as %d from %d", carrier.ErrParams, sh.M, st.M, st.Next)
	}
	if p.cfg.CertifiedSource && !st.Certified.Is6() {
		return nil, fmt.Errorf("%w: source tree %s has no certified address", carrier.ErrParams, st.Tx.TxID())
	}
	p.trees++
	if p.cfg.Trees != nil {
		if err := p.cfg.Trees.Add(st.Tx); err != nil {
			return nil, fmt.Errorf("pubsink: serve tree: %w", err)
		}
	}
	t := &treeState{tx: st.Tx, id: *st.Tx.TxID(), m: st.M, next: st.Next, first: true, addr: st.Certified}
	t.txid = t.id.String()
	if p.cfg.Log != nil {
		if _, err := fmt.Fprintf(p.cfg.Log, "# bgw-tree txid=%s outputs=%d height=%d next=%d chain=real address=%s\n", t.txid, st.M, st.Height, st.Next, st.Certified); err != nil {
			return nil, fmt.Errorf("pubsink: send log: %w", err)
		}
	}
	return t, nil
}

// Prepare mints the next tree ahead of exhaustion: once the current tree has
// lowWater (a quarter of M) or fewer outputs left, so the switch at
// exhaustion costs nothing on the batch path. Commit calls it after each
// write; a caller may call it between batches too.
func (p *Publisher) Prepare(ctx context.Context) error {
	if p.spare != nil || p.cur.m-p.cur.next > p.lowWater || p.cfg.Source != nil {
		// A tree source's next tree is taken at exhaustion: taking it early
		// would reserve it for this run whether or not the run reaches it.
		return nil
	}
	t, err := p.mint(ctx)
	if err != nil {
		return err
	}
	p.spare = t
	return nil
}

// take returns the tree and output the next carrier spends, rotating to the
// spare tree when the current one is exhausted.
func (p *Publisher) take(ctx context.Context) (*treeState, int, error) {
	if p.cur.next >= p.cur.m {
		if p.spare == nil {
			t, err := p.mint(ctx)
			if err != nil {
				return nil, 0, err
			}
			p.spare = t
		}
		p.cur, p.spare = p.spare, nil
	}
	return p.cur, p.cur.next, nil
}

// Build turns a batch into a signed carrier, its BEEF object and its
// submission record. It consumes one tree output and one seq only on
// success. created is stamped when Build starts.
func (p *Publisher) Build(ctx context.Context, b *Batch) (*Sent, error) {
	if b == nil || len(b.Packets) == 0 {
		return nil, ErrBatcherEmpty
	}
	t, vout, err := p.take(ctx)
	if err != nil {
		return nil, err
	}
	if p.cfg.CertifiedSource {
		for _, pk := range b.Packets {
			if err := SetSource(pk, t.addr); err != nil {
				return nil, err
			}
		}
	}
	if p.cfg.Source != nil {
		if err := p.cfg.Source.Use(t.id, vout); err != nil {
			return nil, err
		}
	}
	now := p.cfg.Now()
	created := uint64(now.UnixMicro())
	rec := &record.Record{
		Publisher: p.pub,
		Topic:     p.cfg.Topic,
		Seq:       p.seq,
		Mode:      p.cfg.Mode,
		Packets:   b.Packets,
		Created:   created,
	}
	if _, err := io.ReadFull(p.cfg.Salt, rec.Salt[:]); err != nil {
		return nil, fmt.Errorf("pubsink: salt: %w", err)
	}
	recBytes, err := rec.Encode()
	if err != nil {
		return nil, err
	}
	k, err := carrier.BuildCarrier(ctx, p.signer, t.tx, uint32(vout), recBytes)
	if err != nil {
		return nil, err
	}
	var obj []byte
	enc := EncodingV2
	if t.first || (p.cfg.TreeEvery > 0 && vout%p.cfg.TreeEvery == 0) {
		enc = EncodingAtomic
		obj, err = carrier.AtomicBEEF(k)
	} else {
		obj, err = carrier.BEEFTxidOnly(k)
	}
	if err != nil {
		return nil, err
	}
	if len(obj) > p.cfg.Limit {
		return nil, fmt.Errorf("%w: %s object of %d bytes, limit %d", ErrObject, enc, len(obj), p.cfg.Limit)
	}
	sub, err := carrier.Submission(p.cfg.Topic, obj, p.cfg.Limit)
	if err != nil {
		return nil, err
	}
	t.next++
	t.first = false
	p.seq++
	s := &Sent{Object: obj, Submission: sub, Carrier: *k.TxID(), Entry: SendEntry{
		Pub:         p.pubTag,
		Seq:         rec.Seq,
		CreatedUs:   created,
		Packets:     len(b.Packets),
		PacketBytes: b.Bytes,
		ObjectBytes: len(obj),
		RecordBytes: len(sub),
		Encoding:    enc,
		WindowUs:    b.Window().Microseconds(),
		QueueUs:     queueUs(b, now),
		Trip:        b.Trip.String(),
		ContentID:   objfmt.ContentID(sub),
		Tree:        t.txid[:16],
		Vout:        uint32(vout),
		MaxPackets:  b.MaxPackets,
	}}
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

// queueUs is how long a closed batch waited before Build; zero when the
// batch carries no close time.
func queueUs(b *Batch, now time.Time) int64 {
	if b.Closed.IsZero() {
		return 0
	}
	return max(0, now.Sub(b.Closed).Microseconds())
}

// Commit writes s's submission record to w in one Write and, on success,
// logs the send line, then mints the next tree if the current one is running
// low. A failed write (ErrWrite) logs nothing; the caller may Commit the
// same Sent again on a fresh connection (the plane deduplicates on
// ContentID). Any other error comes after a successful write and must not be
// retried.
func (p *Publisher) Commit(ctx context.Context, w io.Writer, s *Sent) error {
	if _, err := w.Write(s.Submission); err != nil {
		return fmt.Errorf("%w: %w", ErrWrite, err)
	}
	if p.cfg.Log != nil {
		if _, err := io.WriteString(p.cfg.Log, s.Entry.line()); err != nil {
			return fmt.Errorf("pubsink: send log: %w", err)
		}
	}
	return p.Prepare(ctx)
}

// Publish is Build then Commit.
func (p *Publisher) Publish(ctx context.Context, w io.Writer, b *Batch) (*Sent, error) {
	s, err := p.Build(ctx, b)
	if err != nil {
		return nil, err
	}
	return s, p.Commit(ctx, w, s)
}
