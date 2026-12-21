// Package stamp is bgateway's postage profile: what makes a stamp a batch
// stamp under bcommon's postage and carrier packages. The stamp is open (made
// out to no door), so every router on a path checks it from headers, and its
// key is one per sheet, named in the record.
package stamp

import (
	"encoding/hex"
	"fmt"

	"github.com/lightwebinc/bcommon/carrier"
	"github.com/lightwebinc/bcommon/postage"
	"github.com/lightwebinc/bcommon/pushdrop"

	"github.com/lightwebinc/bgateway/internal/record"
	"github.com/lightwebinc/bgateway/internal/tags"
)

// RecordKeyID is the key id of the record output's key.
const RecordKeyID = "batch"

// MaxProof bounds a sheet's proof and a carrier at a verifier of this
// profile (postage.Verifier.MaxBytes): a full record and room around it.
const MaxProof = record.MaxRecordSize + 64<<10

func sheetKeyID(k [record.SheetKeySize]byte) string { return hex.EncodeToString(k[:]) }

// Profile is the batch profile. Check it with a Verifier whose Policy.To is
// nil and whose MaxBytes is MaxProof.
func Profile() postage.Profile {
	return postage.Profile{
		Carrier: carrier.Params{
			Derivation: pushdrop.Derivation{Protocol: tags.Protocol, KeyID: RecordKeyID},
			// Stands in: the stamp's key id is the record's (StampKeyID).
			Funding:    &pushdrop.Derivation{Protocol: tags.Protocol, KeyID: "sheet"},
			FundingTag: []byte(tags.Funding),
			ValidatePayload: func(b []byte) error {
				_, err := record.DecodeBatch(b)
				return err
			},
		},
		Classify: func(b []byte) (bool, error) {
			v, ok := record.IsBatch(b)
			if !ok {
				return false, nil
			}
			if v != 2 {
				return true, fmt.Errorf("%w: record version %d", record.ErrMagic, v)
			}
			return true, nil
		},
		IdentityOf: func(b []byte) ([]byte, error) {
			pub, _, err := record.Peek(b)
			if err != nil {
				return nil, err
			}
			return pub[:], nil
		},
		StampKeyID: func(b []byte) (string, error) {
			_, k, err := record.Peek(b)
			if err != nil {
				return "", err
			}
			return sheetKeyID(k), nil
		},
	}
}

// Params is what a gateway mints a sheet's stamps and its carriers with
// (carrier.FundingLock, carrier.Mint, carrier.SweepAt): the profile's
// derivations with the sheet's key id.
func Params(sheetKey [record.SheetKeySize]byte) carrier.Params {
	p := Profile().Carrier
	p.Funding = &pushdrop.Derivation{Protocol: tags.Protocol, KeyID: sheetKeyID(sheetKey)}
	return p
}
