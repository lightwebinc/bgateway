package realtree

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/lightwebinc/bcommon/goldentest"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bcommon/verify"

	"github.com/lightwebinc/bgateway/internal/stamp"
)

// TestTopicProof: a home mints a topic sheet, proves a topic of it to its
// own identity, and the shared verifier takes the proof; the sheet's stamps
// never reach the link, and each proof uses one.
func TestTopicProof(t *testing.T) {
	ctx := context.Background()
	h, f, n := fundedHome(t)
	f.AutoMine = true
	if _, _, err := h.TopicProof(ctx, 0); !errors.Is(err, ErrNoTopicSheet) {
		t.Fatalf("a proof with no topic sheet: %v", err)
	}
	p := mintParams(2)
	p.SheetKey, p.Interest = &[16]byte{0x7a, 1}, true
	rec, err := h.Mint(ctx, n, p)
	if err != nil {
		t.Fatal(err)
	}
	if !rec.Interest || !rec.Proven() {
		t.Fatalf("the record of a topic sheet: %+v", rec)
	}
	if left := h.Stamps().Left(); left != 0 {
		t.Fatalf("the link's stamp source counts %d stamps of a topic sheet", left)
	}
	st := h.Stamps()
	if _, err := st.Next(ctx); err == nil || st.Since(rec.Height+1) != 0 {
		t.Fatal("the link's stamp source handed out, or counted, a topic sheet's stamp")
	}
	tx, err := rec.Transaction()
	if err != nil {
		t.Fatal(err)
	}
	root, err := tx.MerklePath.ComputeRoot(tx.TxID())
	if err != nil {
		t.Fatal(err)
	}
	tr := &goldentest.Tracker{Roots: map[uint32]string{rec.Height: root.String()}, Tip: rec.Height + 1}
	v := &postage.Verifier{Headers: tr, MaxBytes: stamp.MaxProof}

	name, proof, err := h.TopicProof(ctx, 7)
	if err != nil {
		t.Fatal(err)
	}
	if name != postage.TopicName(*tx.TxID(), 7) {
		t.Fatalf("name %s", name)
	}
	want := postage.TopicID(*tx.TxID(), 7)
	topic, code, why := v.ProveTopic(ctx, proof, &want)
	if code != verify.Verified {
		t.Fatalf("ProveTopic: %s (%s)", code, why)
	}
	var id [33]byte
	copy(id[:], h.Signer().Identity.Compressed())
	if topic.Owner != id || topic.Name != name {
		t.Fatalf("proven to %x as %s", topic.Owner, topic.Name)
	}
	// Asked about another topic, the same proof is refused.
	other := postage.TopicID(*tx.TxID(), 8)
	if _, code, _ := v.ProveTopic(ctx, proof, &other); code != verify.RefusedTopic {
		t.Fatalf("the proof of topic 7 for topic 8: %s", code)
	}
	// Asked again, the same proof comes back and no stamp is used.
	if again, p2, err := h.TopicProof(ctx, 7); err != nil || again != name || !bytes.Equal(p2, proof) {
		t.Fatalf("the proof of topic 7 asked again: %s, %v", again, err)
	}
	if got := h.Trees()[len(h.Trees())-1].Reserved; got != 1 {
		t.Fatalf("%d stamps reserved after one topic proven twice", got)
	}
	// One stamp a proof; the reservation is on disk.
	if _, _, err := h.TopicProof(ctx, 8); err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.TopicProof(ctx, 9); !errors.Is(err, ErrNoTopicSheet) {
		t.Fatalf("a third proof on a sheet of two: %v", err)
	}
	dir := h.Dir()
	h.Close()
	h2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer h2.Close()
	if got := h2.Trees()[len(h2.Trees())-1]; got.Reserved != 2 || !got.Interest {
		t.Fatalf("reopened: %+v", got)
	}
	if h2.st.Version != stateVersionTopic {
		t.Fatalf("state version %d", h2.st.Version)
	}
}
