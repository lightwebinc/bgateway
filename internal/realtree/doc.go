// Package realtree keeps a publisher's home on a regtest chain you run (a
// Teranode regtest node), never mainnet or testnet: the pool is funded by
// mining coinbase, or by a wallet shown to be on that same regtest chain
// (FundFromWallet: the node's headers carry the regtest target, and wallet
// and header source both hold the node's own block).
//
// A publisher keeps a lab key and a coin pool in a home directory (created
// 0700, outside any repository), funds the pool by mining coinbase to its
// own key through the node's JSON-RPC generatetoaddress (coinbase: only on
// a regtest chain you run (development and tests)) or by having a wallet
// on that chain pay it (FundFromWallet, TakeFund), and mints sheets of
// stamps (carrier.BuildSheet) paying the fee from the pool through
// bcommon's producer.Payer. A sheet is settled for real (arcade, or the
// node's sendrawtransaction) and its proof awaited; the sheet, its proof
// and the header of the block that mined it are kept in the home.
//
// Stamps hands a home's unused stamps to a publisher or a link, each once
// across runs. Register mints the station's one registration of certified
// addresses (bcommon bca), apart from any sheet, and Certificate writes an
// address's certificate. A topic sheet proves the home's topics
// (TopicProof). ExportHeaders writes the whole headers a router's -headers
// file needs to bind certificates.
//
// Mining and minting are deliberate steps (bgw-pub chain fund, chain mint):
// publishing never spends coin and never mines. Nothing here prints or logs
// a credential or a private key. The node is trusted to be honest about the
// chain; every answer read from it is still bounded and checked (a header's
// hash, its link to the next, its work against its own nBits, a proof's
// txid and its root against the header).
package realtree
