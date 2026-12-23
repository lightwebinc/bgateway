package carrier

import (
	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction/template/pushdrop"
	"github.com/decred/dcrd/dcrec/secp256k1/v4"

	"github.com/lightwebinc/bgateway/internal/tags"
)

// The locks are PushDrop in its lock-before form, `<key> OP_CHECKSIG <fields>
// OP_2DROP... [OP_DROP]`, WITHOUT a field signature. They are built here from
// go-sdk's own chunk encoder rather than through pushdrop.PushDrop.Lock for
// two reasons: Lock takes a whole wallet.Interface (which ProtoWallet is not),
// and it asks the wallet for the key on every call, where a sheet of M stamps
// needs its key once. A test holds the stamp lock byte-identical to
// bcommon's.

// pushDropLock builds `<key> OP_CHECKSIG <fields...> <drops>`.
func pushDropLock(key *ec.PublicKey, fields ...[]byte) (*script.Script, error) {
	pk := key.Compressed()
	chunks := make([]*script.ScriptChunk, 0, 2+len(fields)+len(fields)/2+1)
	chunks = append(chunks, &script.ScriptChunk{Op: byte(len(pk)), Data: pk}, &script.ScriptChunk{Op: script.OpCHECKSIG})
	for _, f := range fields {
		chunks = append(chunks, pushdrop.CreateMinimallyEncodedScriptChunk(f))
	}
	for n := len(fields); n > 0; n -= 2 {
		if n >= 2 {
			chunks = append(chunks, &script.ScriptChunk{Op: script.Op2DROP})
		} else {
			chunks = append(chunks, &script.ScriptChunk{Op: script.OpDROP})
		}
	}
	return script.NewScriptFromScriptOps(chunks)
}

// decodePushDrop is a strict reader of the locks above: exactly want fields,
// each a minimal data push of at least two bytes (so no OP_0 or OP_N forms
// arise), followed by exactly the drops that clear them and nothing else.
// The key must be a valid compressed point.
func decodePushDrop(s *script.Script, want int) (*ec.PublicKey, [][]byte, bool) {
	raw, fields, ok := decodePushDropRaw(s, want)
	if !ok {
		return nil, nil, false
	}
	key, ok := parseKey(raw)
	if !ok {
		return nil, nil, false
	}
	return key, fields, true
}

// parseKey parses a 33-byte compressed key strictly. go-sdk's compressed
// parse did not check x against the field prime through v1.7.6 (its
// uncompressed parse did), so decred's strict parser gates it first.
func parseKey(raw []byte) (*ec.PublicKey, bool) {
	if _, err := secp256k1.ParsePubKey(raw); err != nil {
		return nil, false
	}
	key, err := ec.PublicKeyFromBytes(raw)
	if err != nil {
		return nil, false
	}
	return key, true
}

// decodePushDropRaw is decodePushDrop without the key parse: it returns the
// 33 key bytes as they stand. A caller either parses them (decodePushDrop) or
// compares them with a key it already verified; the bytes of a valid
// compressed key are unique to it, so equality with a verified key's bytes
// is the same check as a parse followed by a key comparison.
func decodePushDropRaw(s *script.Script, want int) ([]byte, [][]byte, bool) {
	if s == nil || want < 1 {
		return nil, nil, false
	}
	chunks, err := s.Chunks()
	if err != nil {
		return nil, nil, false
	}
	drops := want/2 + want%2
	if len(chunks) != 2+want+drops {
		return nil, nil, false
	}
	if chunks[0].Op != 33 || len(chunks[0].Data) != 33 || chunks[1].Op != script.OpCHECKSIG {
		return nil, nil, false
	}
	fields := make([][]byte, want)
	for i := 0; i < want; i++ {
		c := chunks[2+i]
		if len(c.Data) < 2 || c.Op != pushdrop.CreateMinimallyEncodedScriptChunk(c.Data).Op {
			return nil, nil, false
		}
		fields[i] = c.Data
	}
	for i, n := 2+want, want; n > 0; i, n = i+1, n-2 {
		op := script.OpDROP
		if n >= 2 {
			op = script.Op2DROP
		}
		if chunks[i].Op != op {
			return nil, nil, false
		}
	}
	return chunks[0].Data, fields, true
}

// FundingLock is a stamp's lock: the sheet's stamp key with the funding tag
// as its one field, `<key> OP_CHECKSIG "gw\x01" OP_DROP`. One signature from
// the key spends it, as it would a bare pay-to-public-key.
func FundingLock(key *ec.PublicKey) (*script.Script, error) {
	return pushDropLock(key, []byte(tags.Funding))
}

// DecodeFunding reports whether s is a stamp's lock and returns its key.
func DecodeFunding(s *script.Script) (*ec.PublicKey, bool) {
	key, f, ok := decodePushDrop(s, 1)
	if !ok || string(f[0]) != tags.Funding {
		return nil, false
	}
	return key, true
}
