package pubsink

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"

	"github.com/lightwebinc/shard-common/objfmt"

	"github.com/lightwebinc/bgateway/internal/carrier"
)

// Relay is a loopback stand-in for the plane, for tests and same-host dry
// runs only: it reads BRC-149 submission records from in (what a publisher
// writes to the ingress) and writes each to out as the BRC-149 delivery
// record a consumer that elected the record's first topic receives:
// TopicID[32], u32 BE payload length, the submission record verbatim. It
// has none of the plane's framing, fragmentation, loss or repair, so its
// timings say nothing about the plane.
//
// Every length is bounded before allocation: the object by limit (zero means
// carrier.MaxObjectOpen), the topic list by the record grammar. Relay returns
// the number of records relayed, and nil at a clean EOF between records.
func Relay(in io.Reader, out io.Writer, limit int) (int, error) {
	if limit == 0 {
		limit = carrier.MaxObjectOpen
	}
	br := bufio.NewReaderSize(in, 256<<10)
	n := 0
	for {
		rec, err := readSubmission(br, limit)
		if err == io.EOF {
			return n, nil
		}
		if err != nil {
			return n, err
		}
		r, used, err := objfmt.DecodeBEEFRecord(rec)
		if err != nil || used != len(rec) {
			return n, fmt.Errorf("%w: relay: record does not re-parse: %v", ErrFraming, err)
		}
		if _, err := out.Write(objfmt.EncodeBEEFDelivery(objfmt.TopicID(r.Topics[0]), rec)); err != nil {
			return n, err
		}
		n++
	}
}

// readSubmission reads one submission record, bounding each declared length
// before reading past it. io.EOF means a clean end before a record started.
func readSubmission(br *bufio.Reader, limit int) ([]byte, error) {
	head := make([]byte, 4, 4+objfmt.BEEFRecordMaxEnvelope)
	if _, err := io.ReadFull(br, head); err != nil {
		if err == io.EOF {
			return nil, io.EOF
		}
		return nil, err
	}
	if binary.BigEndian.Uint16(head[0:2]) != objfmt.BEEFRecordTag || head[2] != objfmt.BEEFRecordVer {
		return nil, fmt.Errorf("%w: relay: not a submission record (% x)", ErrFraming, head)
	}
	count := int(head[3])
	if count < 1 || count > objfmt.BEEFMaxTopics {
		return nil, fmt.Errorf("%w: relay: %d topics", ErrFraming, count)
	}
	buf := head
	for i := 0; i < count; i++ {
		l, err := br.ReadByte()
		if err != nil {
			return nil, io.ErrUnexpectedEOF
		}
		if l < 1 || int(l) > objfmt.BEEFMaxTopicLen {
			return nil, fmt.Errorf("%w: relay: topic length %d", ErrFraming, l)
		}
		buf = append(buf, l)
		name := make([]byte, l)
		if _, err := io.ReadFull(br, name); err != nil {
			return nil, io.ErrUnexpectedEOF
		}
		buf = append(buf, name...)
	}
	var ol [4]byte
	if _, err := io.ReadFull(br, ol[:]); err != nil {
		return nil, io.ErrUnexpectedEOF
	}
	objLen := binary.BigEndian.Uint32(ol[:])
	if objLen == 0 || uint64(objLen) > uint64(limit) {
		return nil, fmt.Errorf("%w: relay: object length %d outside 1 to %d", ErrFraming, objLen, limit)
	}
	rec := make([]byte, len(buf)+4+int(objLen))
	copy(rec, buf)
	copy(rec[len(buf):], ol[:])
	if _, err := io.ReadFull(br, rec[len(buf)+4:]); err != nil {
		return nil, io.ErrUnexpectedEOF
	}
	return rec, nil
}
