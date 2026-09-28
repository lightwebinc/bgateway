package carrier

import (
	"bytes"
	"crypto/sha256"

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
// and it asks the wallet for the key on every call, where a tree of M outputs
// needs the flow key once. A test holds these byte-identical to Lock with
// includeSignature false.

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

// parseKey parses a 33-byte compressed key strictly. go-sdk v1.5.2's
// compressed parse does not check x against the field prime (its uncompressed
// parse does), so decred's strict parser gates it first.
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

// FundingLock is a funding-tree output's lock: the flow key with the funding
// tag as its one field, `<flow> OP_CHECKSIG "gw\x01" OP_DROP`. One signature
// from the flow key spends it, as it would a bare pay-to-public-key.
func FundingLock(flow *ec.PublicKey) (*script.Script, error) {
	return pushDropLock(flow, []byte(tags.Funding))
}

// DecodeFunding reports whether s is a funding-tree output lock and returns
// its key.
func DecodeFunding(s *script.Script) (*ec.PublicKey, bool) {
	key, f, ok := decodePushDrop(s, 1)
	if !ok || string(f[0]) != tags.Funding {
		return nil, false
	}
	return key, true
}

// Registration is the BCA registration a tree carries (design section 4):
// SHA-256 of the publisher's compressed identity key, the Merkle root of the
// publisher's committed BCA modifiers, and the 8-byte subnet prefix.
type Registration struct {
	IdentityHash [32]byte
	ModifierRoot [32]byte
	SubnetPrefix [8]byte
}

// NewRegistration fills IdentityHash from the identity key.
func NewRegistration(identity *ec.PublicKey, modifierRoot [32]byte, prefix [8]byte) Registration {
	return Registration{IdentityHash: sha256.Sum256(identity.Compressed()), ModifierRoot: modifierRoot, SubnetPrefix: prefix}
}

// RegistrationLock is the tree's registration output lock: the flow key and
// four fields, the registration tag, the identity hash, the modifier root and
// the prefix. The flow key locks it so the owner's sweep can spend it with
// the rest of the tree.
func RegistrationLock(flow *ec.PublicKey, r Registration) (*script.Script, error) {
	return pushDropLock(flow, []byte(tags.Registration), r.IdentityHash[:], r.ModifierRoot[:], r.SubnetPrefix[:])
}

// DecodeRegistration reports whether s is a registration output lock and
// returns its fields and key.
func DecodeRegistration(s *script.Script) (*Registration, *ec.PublicKey, bool) {
	raw, r, ok := decodeRegistrationRaw(s)
	if !ok {
		return nil, nil, false
	}
	key, ok := parseKey(raw)
	if !ok {
		return nil, nil, false
	}
	return r, key, true
}

func decodeRegistrationRaw(s *script.Script) ([]byte, *Registration, bool) {
	raw, f, ok := decodePushDropRaw(s, 4)
	if !ok || string(f[0]) != tags.Registration || len(f[1]) != 32 || len(f[2]) != 32 || len(f[3]) != 8 {
		return nil, nil, false
	}
	r := &Registration{}
	copy(r.IdentityHash[:], f[1])
	copy(r.ModifierRoot[:], f[2])
	copy(r.SubnetPrefix[:], f[3])
	return raw, r, true
}

// RecordLock is a carrier's output 0: the flow key and the batch record as
// the one field, with no field signature. The input signature (SIGHASH_ALL)
// already covers output 0, so a router verifies one ECDSA signature per batch.
func RecordLock(flow *ec.PublicKey, record []byte) (*script.Script, error) {
	return pushDropLock(flow, record)
}

// DecodeRecordLock returns the key and the record bytes of a carrier's
// output 0. The record aliases the script.
func DecodeRecordLock(s *script.Script) (*ec.PublicKey, []byte, bool) {
	key, f, ok := decodePushDrop(s, 1)
	if !ok {
		return nil, nil, false
	}
	return key, f[0], true
}

// DecodeRecordLockUnder returns the record bytes of a carrier's output 0 when
// it is a record lock under the key whose compressed bytes are key: the same
// strict reading as DecodeRecordLock, with the key compared as bytes instead
// of parsed. key must be a key the caller has already verified (a router's
// cached flow key). The record aliases the script.
func DecodeRecordLockUnder(s *script.Script, key []byte) ([]byte, bool) {
	if len(key) != 33 {
		return nil, false
	}
	raw, f, ok := decodePushDropRaw(s, 1)
	if !ok || !bytes.Equal(raw, key) {
		return nil, false
	}
	return f[0], true
}
