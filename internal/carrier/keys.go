package carrier

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/util"
	"github.com/bsv-blockchain/go-sdk/wallet"

	"github.com/lightwebinc/bgateway/internal/tags"
)

// Signer is the part of a BRC-100 wallet the carrier needs: the identity and
// flow public keys, and a signature over a sighash digest under the flow
// derivation. *wallet.ProtoWallet satisfies it, as does any wallet.Interface,
// and so does FlowSigner.
//
// The narrow interface is deliberate: go-sdk's pushdrop.PushDrop takes a whole
// wallet.Interface, which ProtoWallet is not, and CompletedProtoWallet (which
// is) answers nil, nil to every action method.
type Signer interface {
	GetPublicKey(ctx context.Context, args wallet.GetPublicKeyArgs, originator string) (*wallet.GetPublicKeyResult, error)
	CreateSignature(ctx context.Context, args wallet.CreateSignatureArgs, originator string) (*wallet.CreateSignatureResult, error)
}

var _ Signer = (*wallet.ProtoWallet)(nil)
var _ Signer = (*FlowSigner)(nil)

// Originator is the originator string passed to the Signer.
const Originator = "bgateway"

// NewSigner returns a ProtoWallet over the publisher's identity key.
func NewSigner(identity *ec.PrivateKey) (*wallet.ProtoWallet, error) {
	if identity == nil {
		return nil, errors.New("carrier: nil identity key")
	}
	return wallet.NewProtoWallet(wallet.ProtoWalletArgs{Type: wallet.ProtoWalletArgsTypePrivateKey, PrivateKey: identity})
}

func flowArgs() wallet.EncryptionArgs {
	return wallet.EncryptionArgs{ProtocolID: tags.Protocol, KeyID: tags.KeyIDFlow, Counterparty: tags.Counterparty}
}

// IdentityKey returns the signer's identity public key.
func IdentityKey(ctx context.Context, s Signer) (*ec.PublicKey, error) {
	r, err := s.GetPublicKey(ctx, wallet.GetPublicKeyArgs{IdentityKey: true}, Originator)
	if err != nil {
		return nil, fmt.Errorf("carrier: identity key: %w", err)
	}
	return r.PublicKey, nil
}

// FlowKey returns the publisher-side flow key: [1, "bgateway"], keyID "flow",
// counterparty anyone, forSelf true. Every tree output and carrier input is
// locked to it.
func FlowKey(ctx context.Context, s Signer) (*ec.PublicKey, error) {
	r, err := s.GetPublicKey(ctx, wallet.GetPublicKeyArgs{EncryptionArgs: flowArgs(), ForSelf: util.BoolPtr(tags.ForSelf)}, Originator)
	if err != nil {
		return nil, fmt.Errorf("carrier: flow key: %w", err)
	}
	return r.PublicKey, nil
}

// StampKey returns the key a version 2 sheet's stamps are locked to:
// [1, "bgateway"], the sheet key in hex as the key id, counterparty anyone,
// forSelf true. A reader recomputes it from the identity key and the sheet
// key a record names (internal/stamp).
func StampKey(ctx context.Context, s Signer, sheetKey [16]byte) (*ec.PublicKey, error) {
	args := wallet.EncryptionArgs{ProtocolID: tags.Protocol, KeyID: hex.EncodeToString(sheetKey[:]), Counterparty: tags.Counterparty}
	r, err := s.GetPublicKey(ctx, wallet.GetPublicKeyArgs{EncryptionArgs: args, ForSelf: util.BoolPtr(tags.ForSelf)}, Originator)
	if err != nil {
		return nil, fmt.Errorf("carrier: stamp key: %w", err)
	}
	return r.PublicKey, nil
}

// ExpectedFlowKey is the reader-side derivation: the flow key a publisher
// with identity key publisher must lock its tree outputs to, derived from the
// public identity key alone (bcommon's pushdrop.Derivation.ExpectedLockingKey
// under tags.Flow: the anyone key's deriver, counterparty the publisher,
// forSelf false). A router computes it once per tree.
func ExpectedFlowKey(publisher *ec.PublicKey) (*ec.PublicKey, error) {
	if publisher == nil {
		return nil, errors.New("carrier: nil publisher key")
	}
	return tags.Flow.ExpectedLockingKey(publisher)
}

// ErrScope is returned by FlowSigner for a request outside the flow
// derivation.
var ErrScope = errors.New("carrier: request outside the flow derivation")

// FlowSigner is a Signer scoped to the flow derivation alone: it derives the
// flow private key once at construction and refuses every other protocol, key
// id or counterparty. It exists for publishers and benchmarks that sign many
// carriers, where ProtoWallet would re-derive the key (an ECDH and an HMAC)
// for every signature.
type FlowSigner struct {
	identity *ec.PublicKey
	flow     *ec.PrivateKey
	flowPub  *ec.PublicKey
}

// NewFlowSigner derives the flow key from the identity key.
func NewFlowSigner(identity *ec.PrivateKey) (*FlowSigner, error) {
	if identity == nil {
		return nil, errors.New("carrier: nil identity key")
	}
	k, err := wallet.NewKeyDeriver(identity).DerivePrivateKey(tags.Protocol, tags.KeyIDFlow, tags.Counterparty)
	if err != nil {
		return nil, fmt.Errorf("carrier: derive flow key: %w", err)
	}
	return &FlowSigner{identity: identity.PubKey(), flow: k, flowPub: k.PubKey()}, nil
}

func isFlow(a wallet.EncryptionArgs) bool {
	return a.ProtocolID == tags.Protocol && a.KeyID == tags.KeyIDFlow && a.Counterparty.Type == wallet.CounterpartyTypeAnyone
}

// GetPublicKey answers the identity key, or the flow key with forSelf true.
func (f *FlowSigner) GetPublicKey(_ context.Context, args wallet.GetPublicKeyArgs, _ string) (*wallet.GetPublicKeyResult, error) {
	if args.IdentityKey {
		return &wallet.GetPublicKeyResult{PublicKey: f.identity}, nil
	}
	if !isFlow(args.EncryptionArgs) || !util.PtrToBool(args.ForSelf) {
		return nil, ErrScope
	}
	return &wallet.GetPublicKeyResult{PublicKey: f.flowPub}, nil
}

// CreateSignature signs HashToDirectlySign (or SHA-256 of Data) with the flow
// key.
func (f *FlowSigner) CreateSignature(_ context.Context, args wallet.CreateSignatureArgs, _ string) (*wallet.CreateSignatureResult, error) {
	if !isFlow(args.EncryptionArgs) {
		return nil, ErrScope
	}
	digest := args.HashToDirectlySign
	if len(digest) == 0 {
		d := sha256.Sum256(args.Data)
		digest = d[:]
	}
	sig, err := f.flow.Sign(digest)
	if err != nil {
		return nil, err
	}
	return &wallet.CreateSignatureResult{Signature: sig}, nil
}
