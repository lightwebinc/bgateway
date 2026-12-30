// Package link is the unicast link between two gateways: a stream of framed
// objects that is trusted for nothing. Everything a gateway forwards is
// checked from a carrier, its sheet and headers by bcommon's postage
// verifier; the body of a batch is sealed to a one-time key the receiver
// offered (package seal).
package link

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/lightwebinc/bgateway/internal/stamp"
)

// Frame kinds. A frame of any other kind is skipped.
const (
	// KindSheet is a sheet: Atomic BEEF of the sheet alone with its Merkle
	// path, as postage.Verifier.AddSheet takes it.
	KindSheet byte = 1
	// KindCarrier is a carrier: the raw transaction, as CheckOn takes it.
	KindCarrier byte = 2
	// KindNeedSheet asks for a sheet: its 32-byte txid, in hash byte order.
	KindNeedSheet byte = 3
	// KindCert is a certificate of an inner address of the sender's
	// (bcommon bca), as bca.ParseCert takes it.
	KindCert byte = 4
	// KindNeedCerts asks the peer to show its certificates again: no
	// object. It is answered once on a stream.
	KindNeedCerts byte = 5
	// KindBeat is a beat: a sign of life on the stream (Config.Beat), with
	// no object, sent every interval by both ends. It costs no stamp and
	// proves nothing but that the stream still carries: a peer that does
	// not know it skips it. Kind 6 is reserved for a piece of a sheet
	// (BRC-284).
	KindBeat byte = 7
)

// MaxFrame bounds a frame's kind byte and object.
const MaxFrame = 1 + stamp.MaxProof

// ErrFrame is a frame that breaks the framing: the stream cannot be read on.
var ErrFrame = errors.New("link: bad frame")

// WriteFrame writes one frame: a 4-byte length (big-endian) of the kind byte
// and the object, then both. It makes one Write.
func WriteFrame(w io.Writer, kind byte, object []byte) error {
	if len(object)+1 > MaxFrame {
		return fmt.Errorf("%w: object of %d bytes", ErrFrame, len(object))
	}
	b := make([]byte, 5, 5+len(object))
	binary.BigEndian.PutUint32(b, uint32(len(object)+1)) //nolint:gosec // bounded above
	b[4] = kind
	_, err := w.Write(append(b, object...))
	return err
}

// ReadFrame reads one frame. The length is checked before anything is
// allocated.
func ReadFrame(r io.Reader) (kind byte, object []byte, err error) {
	var h [5]byte
	if _, err := io.ReadFull(r, h[:4]); err != nil {
		return 0, nil, err
	}
	n := binary.BigEndian.Uint32(h[:4])
	if n < 1 || n > MaxFrame {
		return 0, nil, fmt.Errorf("%w: length %d", ErrFrame, n)
	}
	if _, err := io.ReadFull(r, h[4:]); err != nil {
		return 0, nil, fmt.Errorf("%w: %v", ErrFrame, err)
	}
	object = make([]byte, n-1)
	if _, err := io.ReadFull(r, object); err != nil {
		return 0, nil, fmt.Errorf("%w: %v", ErrFrame, err)
	}
	return h[4], object, nil
}
