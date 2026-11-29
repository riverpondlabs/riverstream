package record

// appendVarint appends n as a zigzag-encoded varint, the way a record encodes
// an int32.
func appendVarint(dst []byte, n int32) []byte {
	u := uint32(n<<1) ^ uint32(n>>31)
	return appendUvarint(dst, uint64(u))
}

// appendVarlong appends n as a zigzag-encoded varlong, the way a record
// encodes an int64.
func appendVarlong(dst []byte, n int64) []byte {
	u := uint64(n<<1) ^ uint64(n>>63)
	return appendUvarint(dst, u)
}

// appendUvarint appends u as a little-endian base-128 varint: seven bits per
// byte, with the high bit set on every byte but the last.
func appendUvarint(dst []byte, u uint64) []byte {
	for u >= 0x80 {
		dst = append(dst, byte(u)|0x80)
		u >>= 7
	}
	return append(dst, byte(u))
}

// varintLen returns the number of bytes appendVarint writes for n.
func varintLen(n int32) int {
	u := uint32(n<<1) ^ uint32(n>>31)
	return uvarintLen(uint64(u))
}

// varlongLen returns the number of bytes appendVarlong writes for n.
func varlongLen(n int64) int {
	u := uint64(n<<1) ^ uint64(n>>63)
	return uvarintLen(u)
}

func uvarintLen(u uint64) int {
	n := 1
	for u >= 0x80 {
		u >>= 7
		n++
	}
	return n
}

// readVarint reads the zigzag-encoded varint at the start of b and returns
// its value and size in bytes. A record encodes an int32 in at most five
// bytes; a longer encoding is corrupt.
func readVarint(b []byte) (int32, int, error) {
	u, n, err := readUvarint(b, 5)
	return zigzagDecode32(u), n, err
}

// readVarlong reads the zigzag-encoded varlong at the start of b and returns
// its value and size in bytes. A record encodes an int64 in at most ten
// bytes; a longer encoding is corrupt.
func readVarlong(b []byte) (int64, int, error) {
	u, n, err := readUvarint(b, 10)
	return zigzagDecode64(u), n, err
}

// readUvarint reads the little-endian base-128 varint at the start of b,
// allowing at most maxBytes bytes.
func readUvarint(b []byte, maxBytes int) (uint64, int, error) {
	var x uint64
	var shift uint
	for i := range min(len(b), maxBytes) {
		c := b[i]
		x |= uint64(c&0x7f) << shift
		if c < 0x80 {
			return x, i + 1, nil
		}
		shift += 7
	}
	if len(b) >= maxBytes {
		return 0, 0, corruptf("varint is longer than %d bytes", maxBytes)
	}
	return 0, 0, corruptf("varint is truncated")
}

// zigzagDecode32 undoes the zigzag encoding of a five-byte varint. The value
// is truncated to 32 bits, as an int32 field wraps on the wire.
func zigzagDecode32(u uint64) int32 {
	u = uint64(uint32(u))
	return int32(u>>1) ^ -int32(u&1)
}

func zigzagDecode64(u uint64) int64 {
	return int64(u>>1) ^ -int64(u&1)
}
