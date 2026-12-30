package pubsink

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bsv-blockchain/go-sdk/transaction"

	"github.com/lightwebinc/bgateway/internal/carrier"
	"github.com/lightwebinc/bgateway/internal/lab"
	"github.com/lightwebinc/bgateway/internal/treesource"
)

// mined is a transaction mined on c, standing in for a sheet: the store
// reads no lock.
func mined(t *testing.T, c *lab.Chain, who string) *transaction.Transaction {
	t.Helper()
	src, unlock, err := c.Fund(lab.Key(who), 1000)
	if err != nil {
		t.Fatal(err)
	}
	tx := transaction.NewTransaction()
	tx.AddInputFromTx(src, 0, unlock)
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: src.Outputs[0].LockingScript})
	if err := tx.Sign(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Mine(tx); err != nil {
		t.Fatal(err)
	}
	return tx
}

// TestTreeStoreServes: sheets are served by txid as Atomic BEEF that
// decodes to the sheet with its BUMP, the oldest past the bound is dropped,
// and anything else is refused.
func TestTreeStoreServes(t *testing.T) {
	chain := lab.NewChain(31, 8)
	store := NewTreeStore(2)
	var sheets []*transaction.Transaction
	for _, who := range []string{"a", "b", "c"} {
		tx := mined(t, chain, "tree store "+who)
		if err := store.Add(tx); err != nil {
			t.Fatal(err)
		}
		if err := store.Add(tx); err != nil { // a second Add changes nothing
			t.Fatal(err)
		}
		sheets = append(sheets, tx)
	}
	if store.Len() != 2 {
		t.Fatalf("store holds %d sheets", store.Len())
	}
	srv := httptest.NewServer(store)
	defer srv.Close()
	get := func(path string) (int, []byte) {
		t.Helper()
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, b
	}
	last := *sheets[2].TxID()
	code, body := get(TreePath + last.String())
	if code != http.StatusOK {
		t.Fatalf("recent sheet: %d", code)
	}
	tree, err := treesource.DecodeTreeBEEF(body, last, carrier.MaxObjectOpen)
	if err != nil || tree.MerklePath == nil {
		t.Fatalf("served sheet: %v", err)
	}
	if code, _ := get(TreePath + sheets[0].TxID().String()); code != http.StatusNotFound {
		t.Fatalf("evicted sheet: %d", code)
	}
	for path, want := range map[string]int{
		TreePath + strings.Repeat("00", 32): http.StatusNotFound,
		TreePath + "zz":                     http.StatusBadRequest,
		TreePath + strings.Repeat("g", 64):  http.StatusBadRequest,
		"/other/" + last.String():           http.StatusBadRequest,
	} {
		if code, _ := get(path); code != want {
			t.Fatalf("%s: %d, want %d", path, code, want)
		}
	}
	resp, err := http.Post(srv.URL+TreePath+last.String(), "text/plain", nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("POST: %d", resp.StatusCode)
	}
}
