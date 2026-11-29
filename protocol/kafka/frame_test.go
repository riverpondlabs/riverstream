package kafka

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
)

// ptr returns a pointer to the string.
func ptr(s string) *string {
	return &s
}

// header writes the head of a request as the version has it: key, version,
// correlation id and the client id, a nullable string in every version,
// followed for the flexible kinds by an empty tag section.
func header(key, version int16, correlationID int32, clientID []byte, flexible bool) []byte {
	out := binary.BigEndian.AppendUint16(nil, uint16(key))
	out = binary.BigEndian.AppendUint16(out, uint16(version))
	out = binary.BigEndian.AppendUint32(out, uint32(correlationID))
	// A null client id is -1, which no length of bytes is.
	out = binary.BigEndian.AppendUint16(out, uint16(int16(len(clientID))))
	if clientID == nil {
		binary.BigEndian.PutUint16(out[8:], 0xffff)
	}
	out = append(out, clientID...)
	if flexible {
		return append(out, 0)
	}
	return out
}

func TestParseHeader(t *testing.T) {
	body := []byte{1, 2, 3}
	cases := []struct {
		name     string
		flexible bool
		clientID []byte
		want     *string
	}{
		{"a client id", false, []byte("client"), ptr("client")},
		{"an empty client id", false, []byte{}, ptr("")},
		{"a null client id", false, nil, nil},
		{"a client id in a flexible header", true, []byte("client"), ptr("client")},
		{"an empty client id in a flexible header", true, []byte{}, ptr("")},
		{"a null client id in a flexible header", true, nil, nil},
	}
	for _, c := range cases {
		frame := append(header(3, 1, 7, c.clientID, c.flexible), body...)
		h, rest, err := parseHeader(frame, c.flexible)
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if h.key != 3 || h.version != 1 || h.correlationID != 7 {
			t.Errorf("%s: the header is %+v", c.name, h)
		}
		if (h.clientID == nil) != (c.want == nil) || (c.want != nil && *h.clientID != *c.want) {
			t.Errorf("%s: the client id is %v, want %v", c.name, h.clientID, c.want)
		}
		if !bytes.Equal(rest, body) {
			t.Errorf("%s: what follows the header is % x, want % x", c.name, rest, body)
		}
	}

	// What is not written as the protocol says is refused, whichever way
	// it is wrong.
	bad := []struct {
		name     string
		frame    []byte
		flexible bool
	}{
		{"less than a header", []byte{0, 3, 0, 1}, false},
		{"no room for a client id", []byte{0, 3, 0, 1, 0, 0, 0, 7}, false},
		{"a client id past the frame", []byte{0, 3, 0, 1, 0, 0, 0, 7, 0, 5}, false},
		{"a negative client id length that is not null", []byte{0, 3, 0, 1, 0, 0, 0, 7, 0xff, 0xfe}, false},
		{"no room for a client id in a flexible header", []byte{0, 3, 0, 12, 0, 0, 0, 7}, true},
		{"no tag section after the client id", header(3, 12, 7, []byte("client"), true)[:len(header(3, 12, 7, []byte("client"), true))-1], true},
		{"a tag section that runs past the frame", append(header(3, 12, 7, nil, true)[:10], 1, 0, 9, 'a'), true},
		{"a tag whose size is cut short", append(header(3, 12, 7, nil, true)[:10], 1, 0), true},
		{"a request read as flexible though it is not", header(3, 1, 7, []byte("client"), false), true},
	}
	for _, c := range bad {
		if _, _, err := parseHeader(c.frame, c.flexible); !errors.Is(err, errMalformed) {
			t.Errorf("%s: err = %v, want errMalformed", c.name, err)
		}
	}
}

func TestTakeTags(t *testing.T) {
	// A section of no tag is a zero.
	if count, rest, err := takeTags([]byte{0, 'x'}); err != nil || count != 0 || !bytes.Equal(rest, []byte{'x'}) {
		t.Errorf("an empty section: count %d, rest % x, err %v", count, rest, err)
	}
	// A section of one tag, numbered zero, of three bytes.
	if count, rest, err := takeTags([]byte{1, 0, 3, 'a', 'b', 'c', 'x'}); err != nil || count != 1 || !bytes.Equal(rest, []byte{'x'}) {
		t.Errorf("a section of one tag: count %d, rest % x, err %v", count, rest, err)
	}
	for _, bad := range [][]byte{{2, 0, 1, 'a'}, {1}, {1, 0, 99, 'a'}, {1, 0}} {
		if _, _, err := takeTags(bad); !errors.Is(err, errMalformed) {
			t.Errorf("a tag section % x: err = %v, want errMalformed", bad, err)
		}
	}
}

func TestAppendResponseHeader(t *testing.T) {
	if got := appendResponseHeader(nil, 7, false); !bytes.Equal(got, []byte{0, 0, 0, 7}) {
		t.Errorf("a header: % x", got)
	}
	if got := appendResponseHeader([]byte{9}, 7, true); !bytes.Equal(got, []byte{9, 0, 0, 0, 7, 0}) {
		t.Errorf("a flexible header: % x", got)
	}
}

func TestPeekHeader(t *testing.T) {
	key, version, err := peekHeader([]byte{0, 18, 0, 4, 0, 0, 0, 1, 9})
	if err != nil || key != 18 || version != 4 {
		t.Errorf("key %d, version %d, err %v", key, version, err)
	}
	if _, _, err := peekHeader([]byte{0, 18, 0, 4, 0, 0}); !errors.Is(err, errMalformed) {
		t.Errorf("a frame too short: err = %v, want errMalformed", err)
	}
}
