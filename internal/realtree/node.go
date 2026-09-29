package realtree

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-sdk/block"
	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/lightwebinc/bcommon/nodeapi"
	"github.com/lightwebinc/bcommon/publish"

	"github.com/lightwebinc/bgateway/internal/bca"
	"github.com/lightwebinc/bgateway/internal/lab"
)

// Node is the chain a home mints on: the node's JSON-RPC (mining and, with
// an rpc settler, submission), its asset API (blocks, proofs, headers) and
// the settlement leg a tree is submitted through.
type Node struct {
	RPC     *nodeapi.RPC
	Asset   *nodeapi.Asset
	Settler publish.Settler
	// Client reads raw headers from the asset API; nil is a client that takes
	// no proxy from the environment, with a 30 s timeout.
	Client *http.Client
}

// maxAuthFile bounds an RPC credentials file.
const maxAuthFile = 4 << 10

// ErrAuth refuses an RPC credentials file. Its messages never quote the
// file's contents.
var ErrAuth = errors.New("realtree: rpc credentials file")

// ReadRPCAuth reads a node's RPC basic-auth credentials from path: one line
// "user:password", a regular file with no group or other permission bits.
// Nothing it returns in an error comes from the file's contents.
func ReadRPCAuth(path string) (user, pass string, err error) {
	fi, err := os.Stat(path)
	if err != nil {
		return "", "", fmt.Errorf("%w: %w", ErrAuth, err)
	}
	if !fi.Mode().IsRegular() {
		return "", "", fmt.Errorf("%w: %s is not a regular file", ErrAuth, path)
	}
	if fi.Mode().Perm()&0o077 != 0 {
		return "", "", fmt.Errorf("%w: %s is mode %v; credentials must be 0600", ErrAuth, path, fi.Mode().Perm())
	}
	if fi.Size() > maxAuthFile {
		return "", "", fmt.Errorf("%w: %s exceeds %d bytes", ErrAuth, path, maxAuthFile)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", "", fmt.Errorf("%w: %w", ErrAuth, err)
	}
	line := strings.TrimRight(string(raw), "\r\n")
	if strings.ContainsAny(line, "\r\n") {
		return "", "", fmt.Errorf("%w: %s must hold one line, user:password", ErrAuth, path)
	}
	user, pass, ok := strings.Cut(line, ":")
	if !ok || user == "" {
		return "", "", fmt.Errorf("%w: %s must hold one line, user:password", ErrAuth, path)
	}
	return user, pass, nil
}

// noProxyTransport takes no proxy from the environment: the headers read
// here become a router's trust anchor, and an HTTP_PROXY would let a host
// named nowhere in the configuration answer for the node (bcommon's nodeapi
// holds the same rule).
var noProxyTransport = &http.Transport{
	Proxy:               nil,
	ForceAttemptHTTP2:   true,
	DialContext:         (&net.Dialer{Timeout: 10 * time.Second}).DialContext,
	TLSClientConfig:     &tls.Config{MinVersion: tls.VersionTLS12},
	TLSHandshakeTimeout: 10 * time.Second,
	MaxIdleConns:        4,
	IdleConnTimeout:     30 * time.Second,
}

func (n Node) client() *http.Client {
	if n.Client != nil {
		return n.Client
	}
	return &http.Client{Transport: noProxyTransport, Timeout: 30 * time.Second}
}

// getRaw fetches an asset API path, refusing a body over limit and retrying
// a 429 a few times.
func (n Node) getRaw(ctx context.Context, path string, limit int64) ([]byte, error) {
	if n.Asset == nil || n.Asset.Base == "" {
		return nil, errors.New("realtree: no asset API configured")
	}
	url := strings.TrimRight(n.Asset.Base, "/") + path
	for attempt := 0; ; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return nil, err
		}
		resp, err := n.client().Do(req)
		if err != nil {
			return nil, err
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
		resp.Body.Close()
		if err != nil {
			return nil, err
		}
		if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Duration(attempt+1) * 500 * time.Millisecond):
			}
			continue
		}
		if resp.StatusCode != http.StatusOK {
			msg := string(body)
			if len(msg) > 200 {
				msg = msg[:200]
			}
			return nil, &nodeapi.HTTPError{Method: http.MethodGet, Path: path, Status: resp.StatusCode, Body: msg}
		}
		if int64(len(body)) > limit {
			return nil, fmt.Errorf("GET %s: %w (%d bytes)", path, nodeapi.ErrBodyTooLarge, limit)
		}
		return body, nil
	}
}

// ErrHeader is a header the node answered that fails a check: its hash, its
// link to the next header, or its work against its own nBits.
var ErrHeader = errors.New("realtree: header check failed")

// checkWork holds a header to its own nBits target, as a node validating it
// would.
func checkWork(h *block.Header) error {
	target, err := bca.CompactTarget(h.Bits)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrHeader, err)
	}
	if !lab.MeetsTarget(h.Hash(), target) {
		return fmt.Errorf("%w: block %s does not meet its nBits %08x", ErrHeader, h.Hash(), h.Bits)
	}
	return nil
}

// HeaderByHash reads the whole 80-byte header of block hash and checks that
// it hashes to hash and meets its own nBits target.
func (n Node) HeaderByHash(ctx context.Context, hash string) (*block.Header, error) {
	want, err := chainhash.NewHashFromHex(hash)
	if err != nil {
		return nil, fmt.Errorf("%w: %q is not a block hash", ErrHeader, hash)
	}
	raw, err := n.getRaw(ctx, "/api/v1/header/"+want.String(), block.HeaderSize)
	if err != nil {
		return nil, err
	}
	h, err := parseHeader(raw)
	if err != nil {
		return nil, err
	}
	if h.Hash() != *want {
		return nil, fmt.Errorf("%w: asked for block %s, the node answered %s", ErrHeader, want, h.Hash())
	}
	return h, checkWork(h)
}

func parseHeader(raw []byte) (*block.Header, error) {
	if len(raw) != block.HeaderSize {
		return nil, fmt.Errorf("%w: %d bytes, want %d", ErrHeader, len(raw), block.HeaderSize)
	}
	h, err := block.NewHeaderFromBytes(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrHeader, err)
	}
	return h, nil
}

// maxHeadersPerRead bounds one bulk header read (80 KB).
const maxHeadersPerRead = 1000

// headersBack reads up to k headers from block hash back towards genesis,
// newest first. It checks that the first hashes to hash and that each links
// to the next by its previous-block hash; work is the caller's to check.
func (n Node) headersBack(ctx context.Context, hash chainhash.Hash, k int) ([]*block.Header, error) {
	k = min(max(k, 1), maxHeadersPerRead)
	raw, err := n.getRaw(ctx, "/api/v1/headers/"+hash.String()+"?n="+strconv.Itoa(k), int64(k)*block.HeaderSize)
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 || len(raw)%block.HeaderSize != 0 {
		return nil, fmt.Errorf("%w: %d bytes is not a whole number of headers", ErrHeader, len(raw))
	}
	out := make([]*block.Header, 0, len(raw)/block.HeaderSize)
	want := hash
	for off := 0; off < len(raw); off += block.HeaderSize {
		h, err := parseHeader(raw[off : off+block.HeaderSize])
		if err != nil {
			return nil, err
		}
		if got := h.Hash(); got != want {
			return nil, fmt.Errorf("%w: expected block %s, the node answered %s", ErrHeader, want, got)
		}
		out = append(out, h)
		want = h.PrevHash
	}
	return out, nil
}
