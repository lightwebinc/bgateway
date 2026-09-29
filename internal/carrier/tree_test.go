package carrier

import (
	"context"
	"errors"
	"testing"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/tags"
)

// treeOutputsFull is the first pass's TreeOutputs, which decoded every
// funding lock (two key parses each). The byte-compare scan must give the
// same answer on every tree.
func treeOutputsFull(tree *transaction.Transaction) (int, *ec.PublicKey, error) {
	var key *ec.PublicKey
	for i, o := range tree.Outputs {
		k, ok := DecodeFunding(o.LockingScript)
		if !ok {
			if i == 0 {
				return 0, nil, ErrLock
			}
			return i, key, nil
		}
		if key == nil {
			key = k
		} else if !key.IsEqual(k) {
			return 0, nil, ErrKey
		}
	}
	return len(tree.Outputs), key, nil
}

func cloneTree(t *transaction.Transaction) *transaction.Transaction {
	c := t.ShallowClone()
	c.Outputs = make([]*transaction.TransactionOutput, len(t.Outputs))
	for i, o := range t.Outputs {
		s := append(script.Script{}, *o.LockingScript...)
		c.Outputs[i] = &transaction.TransactionOutput{Satoshis: o.Satoshis, LockingScript: &s}
	}
	return c
}

// lockVariants are locks a hostile tree might carry in place of a funding
// output: a funding lock under another key, the registration, the same key
// and tag in a non-minimal push, an invalid key, a tag of another kind, and
// garbage.
func lockVariants(t *testing.T, flow *ec.PublicKey) map[string]*script.Script {
	t.Helper()
	other, err := ExpectedFlowKey(lab.Key("tree variant stranger").PubKey())
	if err != nil {
		t.Fatal(err)
	}
	otherFund, _ := FundingLock(other)
	reg, _ := RegistrationLock(flow, Registration{})
	good, _ := FundingLock(flow)
	nonMinimal := &script.Script{}
	_ = nonMinimal.AppendPushData(flow.Compressed())
	_ = nonMinimal.AppendOpcodes(script.OpCHECKSIG, script.OpPUSHDATA1)
	*nonMinimal = append(*nonMinimal, byte(len(tags.Funding)))
	*nonMinimal = append(*nonMinimal, tags.Funding...)
	_ = nonMinimal.AppendOpcodes(script.OpDROP)
	badKey := append(script.Script{}, *good...)
	copy(badKey[2:34], []byte("\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff"))
	otherTag, _ := pushDropLock(flow, []byte("gw\x09"))
	record, _ := RecordLock(flow, []byte("rec"))
	return map[string]*script.Script{
		"other key":      otherFund,
		"registration":   reg,
		"non-minimal":    nonMinimal,
		"bad key":        &badKey,
		"other tag":      otherTag,
		"record":         record,
		"garbage":        {0x6a, 0x01, 0x02},
		"empty":          {},
		"good key again": good,
	}
}

// Regression: TreeOutputs decoded every funding lock. It now decodes output
// 0 and compares the rest as bytes; on every mutation it must agree with the
// full decode.
func TestTreeOutputsMatchesFullDecode(t *testing.T) {
	f := newFixture(t, flowSigner, 8)
	flow, _ := DecodeFunding(f.tree.Outputs[0].LockingScript)
	vars := lockVariants(t, flow)
	check := func(name string, tree *transaction.Transaction) {
		t.Helper()
		m1, k1, e1 := TreeOutputs(tree)
		m2, k2, e2 := treeOutputsFull(tree)
		if (e1 == nil) != (e2 == nil) || m1 != m2 || (e1 != nil && !errors.Is(e1, e2)) {
			t.Fatalf("%s: byte scan (%d, %v) != full decode (%d, %v)", name, m1, e1, m2, e2)
		}
		if e1 == nil && !k1.IsEqual(k2) {
			t.Fatalf("%s: keys differ", name)
		}
	}
	check("as built", f.tree)
	for vname, v := range vars {
		for _, at := range []int{0, 1, 4, 7, 8, 9} {
			tree := cloneTree(f.tree)
			s := append(script.Script{}, *v...)
			tree.Outputs[at].LockingScript = &s
			check(vname+"@"+string(rune('0'+at)), tree)
		}
	}
	// Truncated: nothing but funding outputs.
	tree := cloneTree(f.tree)
	tree.Outputs = tree.Outputs[:f.m]
	check("funding only", tree)
	tree.Outputs = nil
	if _, _, err := TreeOutputs(tree); !errors.Is(err, ErrLock) {
		t.Fatalf("empty tree: %v", err)
	}
}

func TestReadTree(t *testing.T) {
	f := newFixture(t, flowSigner, 8)
	sh, err := ReadTree(f.tree)
	if err != nil {
		t.Fatal(err)
	}
	want, _ := ExpectedFlowKey(f.identity.PubKey())
	if sh.M != 8 || !sh.Change || !sh.FlowKey.IsEqual(want) || string(sh.FlowKeyBytes[:]) != string(want.Compressed()) ||
		sh.Registration.ModifierRoot[0] != 0x5a || sh.Lock != f.tree.Outputs[0].LockingScript {
		t.Fatalf("shape wrong: %+v", sh)
	}
	// Without the change output.
	noChange := cloneTree(f.tree)
	noChange.Outputs = noChange.Outputs[:9]
	if sh, err := ReadTree(noChange); err != nil || sh.Change || sh.M != 8 {
		t.Fatalf("no change: %v", err)
	}
	// A second trailing output, no registration, a registration under
	// another key: each refused.
	extra := cloneTree(f.tree)
	extra.Outputs = append(extra.Outputs, extra.Outputs[9])
	flow, _ := DecodeFunding(f.tree.Outputs[0].LockingScript)
	vars := lockVariants(t, flow)
	stranger, _ := ExpectedFlowKey(lab.Key("tree variant stranger").PubKey())
	strangerReg, _ := RegistrationLock(stranger, Registration{})
	wrongReg := cloneTree(f.tree)
	wrongReg.Outputs[8].LockingScript = strangerReg
	noReg := cloneTree(f.tree)
	noReg.Outputs[8].LockingScript = vars["garbage"]
	for name, tree := range map[string]*transaction.Transaction{
		"two trailing outputs":          extra,
		"no registration":               noReg,
		"registration under a stranger": wrongReg,
		"funding only":                  &transaction.Transaction{Outputs: f.tree.Outputs[:8]},
	} {
		if _, err := ReadTree(tree); err == nil {
			t.Fatalf("%s: accepted", name)
		}
	}
}

// BuildTree without change leaves no output past the registration.
func TestReadTreeBuiltWithoutChange(t *testing.T) {
	ctx := context.Background()
	c := lab.NewChain(13, 8)
	s, _ := NewFlowSigner(lab.Key("no change publisher"))
	src, unlock, err := c.Fund(lab.Key("no change funder"), 100)
	if err != nil {
		t.Fatal(err)
	}
	tree, err := BuildTree(ctx, s, TreeParams{Outputs: 4, Satoshis: 1}, Funding{Source: src, Vout: 0, Unlocker: unlock})
	if err != nil {
		t.Fatal(err)
	}
	if sh, err := ReadTree(tree); err != nil || sh.Change || sh.M != 4 || len(tree.Outputs) != 5 {
		t.Fatalf("%v", err)
	}
}

// A carrier with a Merkle proof of its own is refused by the router's parse
// (ParseCarrierUnder): a carrier is never mined. ParseCarrier leaves the
// refusal to its caller (pubsink logs such a carrier and refuses it in its
// verifier).
func TestParseCarrierRefusesProof(t *testing.T) {
	f := newFixture(t, flowSigner, 2)
	k, err := BuildCarrier(context.Background(), f.signer, f.tree, 0, f.record(t, 1, 1))
	if err != nil {
		t.Fatal(err)
	}
	proven := k.ShallowClone()
	proven.MerklePath = f.tree.MerklePath
	key, _ := DecodeFunding(f.tree.Outputs[0].LockingScript)
	if _, err := ParseCarrierUnder(proven, key, key.Compressed(), 1); !errors.Is(err, ErrProven) || !errors.Is(err, ErrShape) {
		t.Fatalf("ParseCarrierUnder: %v", err)
	}
	if _, err := ParseCarrierUnder(k, key, key.Compressed(), 1); err != nil {
		t.Fatalf("unproven carrier: %v", err)
	}
}

// ParseCarrierUnder compares the record lock's key as bytes; on every
// carrier it must agree with ParseCarrier run with the source output
// attached followed by the router's key comparison.
func TestParseCarrierUnderAgrees(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, flowSigner, 4)
	key, _ := DecodeFunding(f.tree.Outputs[0].LockingScript)
	flow := key.Compressed()
	rec := f.record(t, 1, 1)
	good, err := BuildCarrier(ctx, f.signer, f.tree, 0, rec)
	if err != nil {
		t.Fatal(err)
	}
	mut := func(fn func(*transaction.Transaction)) *transaction.Transaction {
		c := good.ShallowClone()
		c.Outputs = []*transaction.TransactionOutput{{Satoshis: good.Outputs[0].Satoshis, LockingScript: good.Outputs[0].LockingScript}}
		fn(c)
		return c
	}
	vars := lockVariants(t, key)
	cases := map[string]*transaction.Transaction{
		"good":        good,
		"final":       mut(func(c *transaction.Transaction) { c.Inputs[0].SequenceNumber = transaction.DefaultSequenceNumber }),
		"early":       mut(func(c *transaction.Transaction) { c.LockTime = 5 }),
		"odd seq":     mut(func(c *transaction.Transaction) { c.Inputs[0].SequenceNumber = 7 }),
		"fee":         mut(func(c *transaction.Transaction) { c.Outputs[0].Satoshis = 0 }),
		"two outputs": mut(func(c *transaction.Transaction) { c.Outputs = append(c.Outputs, c.Outputs[0]) }),
	}
	for name, v := range vars {
		cases["output "+name] = mut(func(c *transaction.Transaction) { c.Outputs[0].LockingScript = v })
	}
	for name, k := range cases {
		a := k.ShallowClone()
		a.Inputs[0].SourceTransaction = nil
		a.Inputs[0].SetSourceTxOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: f.tree.Outputs[0].LockingScript})
		pa, errA := ParseCarrier(a)
		if errA == nil && !pa.OutputKey.IsEqual(key) {
			errA = ErrNotRecord // the router's comparison
		}
		pb, errB := ParseCarrierUnder(k, key, flow, 1)
		if (errA == nil) != (errB == nil) {
			t.Fatalf("%s: ParseCarrier %v, ParseCarrierUnder %v", name, errA, errB)
		}
		for _, s := range []error{ErrMineable, ErrNotRecord, ErrFee, ErrShape} {
			if errors.Is(errA, s) != errors.Is(errB, s) {
				t.Fatalf("%s: %v against %v", name, errA, errB)
			}
		}
		if errA == nil && string(pa.Record) != string(pb.Record) {
			t.Fatalf("%s: records differ", name)
		}
	}
}

// BenchmarkReadTree is the whole tree layout read a cold tree check makes.
func BenchmarkReadTree(b *testing.B) {
	for _, m := range []int{16, 256, 1024} {
		b.Run(map[int]string{16: "M16", 256: "M256", 1024: "M1024"}[m], func(b *testing.B) {
			f := newFixture(b, flowSigner, m)
			b.ReportAllocs()
			for b.Loop() {
				if sh, err := ReadTree(f.tree); err != nil || sh.M != m {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(m), "ns/output")
		})
	}
}

// BenchmarkParseCarrierUnder is the router's per-batch carrier parse on a
// held tree: shape rules, and the record lock's key compared as bytes.
func BenchmarkParseCarrierUnder(b *testing.B) {
	for _, n := range []int{1, 64} {
		b.Run(map[int]string{1: "1x1280", 64: "64x1280"}[n], func(b *testing.B) {
			f := newFixture(b, flowSigner, 1)
			k, err := BuildCarrier(b.Context(), f.signer, f.tree, 0, f.record(b, 1, n))
			if err != nil {
				b.Fatal(err)
			}
			key, _ := DecodeFunding(f.tree.Outputs[0].LockingScript)
			flow := key.Compressed()
			b.ReportAllocs()
			for b.Loop() {
				if _, err := ParseCarrierUnder(k, key, flow, 1); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// TreeParams.Fee is withheld from the change, and only from the change:
// without a change script the remainder is the fee already.
func TestBuildTreeFee(t *testing.T) {
	ctx := context.Background()
	c := lab.NewChain(17, 8)
	s, _ := NewFlowSigner(lab.Key("fee publisher"))
	src, unlock, err := c.Fund(lab.Key("fee funder"), 1000)
	if err != nil {
		t.Fatal(err)
	}
	change := src.Outputs[0].LockingScript
	f := Funding{Source: src, Vout: 0, Unlocker: unlock}
	tree, err := BuildTree(ctx, s, TreeParams{Outputs: 4, Satoshis: 2, Change: change, Fee: 300}, f)
	if err != nil {
		t.Fatal(err)
	}
	// 4 x 2 + 1 (registration) = 9 in outputs, 300 fee, 691 change.
	if len(tree.Outputs) != 6 || tree.Outputs[5].Satoshis != 691 || tree.TotalOutputSatoshis() != 700 {
		t.Fatalf("outputs %d, change %d, total %d", len(tree.Outputs), tree.Outputs[5].Satoshis, tree.TotalOutputSatoshis())
	}
	if sh, err := ReadTree(tree); err != nil || !sh.Change || sh.M != 4 {
		t.Fatalf("%v", err)
	}
	// A fee that takes the whole remainder leaves no change output.
	tree, err = BuildTree(ctx, s, TreeParams{Outputs: 4, Satoshis: 2, Change: change, Fee: 991}, f)
	if err != nil || len(tree.Outputs) != 5 {
		t.Fatalf("exact fee: %v", err)
	}
	if _, err := BuildTree(ctx, s, TreeParams{Outputs: 4, Satoshis: 2, Change: change, Fee: 992}, f); !errors.Is(err, ErrParams) {
		t.Fatalf("fee past the funding: %v", err)
	}
	if _, err := BuildTree(ctx, s, TreeParams{Outputs: 4, Satoshis: 2, Change: change, Fee: ^uint64(0)}, f); !errors.Is(err, ErrParams) {
		t.Fatalf("overflowing fee: %v", err)
	}
	// Without a change script the fee is ignored: the remainder is the fee.
	tree, err = BuildTree(ctx, s, TreeParams{Outputs: 4, Satoshis: 2, Fee: 5000}, f)
	if err != nil || len(tree.Outputs) != 5 || tree.TotalOutputSatoshis() != 9 {
		t.Fatalf("no change: %v", err)
	}
}
