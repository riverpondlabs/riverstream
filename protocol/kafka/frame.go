package kafka

import (
	"encoding/binary"
	"errors"

	"github.com/riverpondlabs/riverstream/protocol"
)

// requestHeader is the head of a request: what request it is, and the id its
// answer is to carry.
type requestHeader struct {
	key           int16
	version       int16
	correlationID int32
	clientID      *string
}

// errMalformed reports a request that is not written as the protocol says.
// The broker cannot say what a malformed request asked for, so there is no
// answer to give: as Kafka does, the connection is closed.
var errMalformed = errors.New("kafka: malformed request")

// peekHeader reads the key and version at the start of a frame, which say how
// the rest of the header is written.
func peekHeader(frame []byte) (key, version int16, err error) {
	if len(frame) < 8 {
		return 0, 0, errMalformed
	}
	return int16(binary.BigEndian.Uint16(frame)), int16(binary.BigEndian.Uint16(frame[2:])), nil
}

// parseHeader reads the request header at the start of a frame, and returns
// what follows it: the request's body.
//
// The client id is a nullable string in every version of the header, the
// flexible ones (KIP-482) included: what they add is a tag section after it,
// of which the broker knows no tag, so any that are there are skipped.
func parseHeader(frame []byte, flexible bool) (requestHeader, []byte, error) {
	var h requestHeader
	key, version, err := peekHeader(frame)
	if err != nil {
		return h, nil, err
	}
	h.key, h.version, h.correlationID = key, version, int32(binary.BigEndian.Uint32(frame[4:]))
	body := frame[8:]
	if len(body) < 2 {
		return h, nil, errMalformed
	}
	// The length is that of the client id, or -1 for none at all. Any
	// other negative one is not written as the protocol says.
	n := int(int16(binary.BigEndian.Uint16(body)))
	body = body[2:]
	switch {
	case n == -1:
	case n < 0 || n > len(body):
		return h, nil, errMalformed
	default:
		clientID := string(body[:n])
		h.clientID, body = &clientID, body[n:]
	}
	if flexible {
		_, rest, err := takeTags(body)
		if err != nil {
			return h, nil, err
		}
		body = rest
	}
	return h, body, nil
}

// takeTags skips a tag section: a count of tags as an unsigned varint, and
// then each tag's number, its size as an unsigned varint, and its bytes. It
// returns the count and what follows the section.
func takeTags(b []byte) (count int, rest []byte, err error) {
	n, width := binary.Uvarint(b)
	if width <= 0 || n > uint64(len(b)-width) {
		return 0, nil, errMalformed
	}
	b = b[width:]
	for range n {
		_, w := binary.Uvarint(b)
		if w <= 0 {
			return 0, nil, errMalformed
		}
		b = b[w:]
		size, w := binary.Uvarint(b)
		if w <= 0 || size > uint64(len(b)-w) {
			return 0, nil, errMalformed
		}
		b = b[w+int(size):]
	}
	return int(n), b, nil
}

// appendResponseHeader writes the head of a response to a frame: the id of
// the request it answers, and for a flexible request an empty tag section.
func appendResponseHeader(dst protocol.Frame, correlationID int32, flexible bool) protocol.Frame {
	dst = protocol.Frame(binary.BigEndian.AppendUint32(dst, uint32(correlationID)))
	if flexible {
		return append(dst, 0)
	}
	return dst
}
