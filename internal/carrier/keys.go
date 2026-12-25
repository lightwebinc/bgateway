package carrier

import (
	"context"
	"encoding/hex"
	"fmt"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/util"
	"github.com/bsv-blockchain/go-sdk/wallet"

	"github.com/lightwebinc/bgateway/internal/tags"
)

// Signer is the part of a BRC-100 wallet a sheet needs: the key its stamps
// are locked to. *wallet.ProtoWallet satisfies it, as does any
// wallet.Interface.
type Signer interface {
	GetPublicKey(ctx context.Context, args wallet.GetPublicKeyArgs, originator string) (*wallet.GetPublicKeyResult, error)
}

var _ Signer = (*wallet.ProtoWallet)(nil)

// Originator is the originator string passed to the Signer.
const Originator = "bgateway"

// StampKey returns the key a sheet's stamps are locked to:
// [1, "ip gateway"], the sheet key in hex as the key id, counterparty anyone,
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
