//go:build bdk && cgo

package backends

import "github.com/bsv-blockchain/go-sdk/transaction/bdk"

const bdkAvailable = true

// InstallBDK selects the BSV node's native libsecp256k1 (GoBDK) for go-sdk's
// signing and verification, through go-sdk's transaction/bdk adapter. It needs
// cgo and a GoBDK prebuilt library for the platform (Linux or macOS, amd64 or
// arm64).
func InstallBDK() {
	bdk.InstallSignatureBackend()
}

func installBDK() { InstallBDK() }
