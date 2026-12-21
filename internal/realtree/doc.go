// Package realtree mints bgateway funding trees on a regtest chain you run
// (a Teranode regtest node), never mainnet or testnet: the pool is funded
// by mining coinbase, or by a wallet shown to be on that same regtest chain
// (FundFromWallet: the node's headers carry the regtest target, and wallet
// and header source both hold the node's own block).
//
// Everywhere else in this repository a funding tree is mined on the
// synthetic lab chain (internal/lab), whose headers no node knows. Here a
// publisher keeps a lab key and a coin pool in a home directory (created
// 0700, outside any repository), funds the pool by mining coinbase to its
// own key through the node's JSON-RPC generatetoaddress (coinbase: only on
// a regtest chain you run (development and tests)) or by having a wallet
// on that chain pay it (FundFromWallet, TakeFund), and mints
// bgateway's own funding tree (carrier.BuildTree, with its certified-address
// registration output) paying the fee from the pool through bcommon's
// producer.Payer. The tree is settled for real (arcade, or the node's
// sendrawtransaction) and its proof awaited; the certified address is then
// derived and verified under the lab work rule against the real header of
// the block that mined it, and the tree, its proof, that header and a flow
// descriptor naming the address are kept in the home.
//
// A Source hands those trees to a pubsink.Publisher, which spends them as it
// spends lab trees, and ExportHeaders writes the whole headers a router's
// -headers file needs to bind the certified addresses.
//
// Mining and minting are deliberate steps (bgw-pub chain fund, chain mint):
// publishing never spends coin and never mines. Nothing here prints or logs
// a credential or a private key. The node is trusted to be honest about the
// chain; every answer read from it is still bounded and checked (a header's
// hash, its link to the next, its work against its own nBits, a proof's
// txid and its root against the header).
package realtree
