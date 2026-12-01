package record

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

// Before Kafka 0.11 a producer wrote its records as a message set: a
// sequence of messages, each carrying one record's key and value, and a
// consumer read them back as the same. Batches took their place, and a log
// keeps batches only. The two functions here convert between the formats, so
// that a client speaking an old version of the protocol is answered as Kafka
// answers it: a message set a producer sends becomes batches, and batches a
// consumer asks for become a message set.
//
// A message set is a sequence of messages, each of which begins with the
// offset it sits at and its size, which is where the next message begins:
//
//	offset  int64
//	size    int32
//	message
//
// A message is a checksum, a format version, an attributes byte and the
// record itself:
//
//	crc        int32   over every byte of the message after it
//	magic      byte    0 for the first format, 1 for the second
//	attributes byte    the codec in its low three bits
//	timestamp  int64   only the second format carries one
//	keyLen     int32   -1 for a null key
//	key
//	valueLen   int32   -1 for a null value
//	value
//
// A message whose records are compressed carries a message set in its value,
// and not records. Its own attributes name the codec; the messages it holds
// are never compressed themselves, and in the second format their offsets
// are relative to the message's.

// messageSetLen is what every entry of a message set begins with: its
// offset and its size.
const messageSetLen = 12

// Byte offsets of the fields of a message.
const (
	offMessageCRC        = 0
	offMessageMagic      = 4
	offMessageAttributes = 5
	offMessageTimestamp  = 6
	// messageFixedLen0 is what a message of the first format carries before
	// its key, and messageFixedLen1 what one of the second does, which adds
	// a timestamp.
	messageFixedLen0 = 6
	messageFixedLen1 = 14
)

// legacyAttributes carries the codec of a message in its low three bits, as
// both formats do, and the second format carries who set its timestamp in
// the fourth bit.
const (
	legacyTimestampTypeBit byte = 0x8
)

// NoTimestamp is the timestamp a record carries when it has none, which the
// messages of the first format all have: the format carries no timestamp,
// and the batch they become keeps it out.
const NoTimestamp = int64(-1)

// noTimestamp is NoTimestamp by its short name.
const noTimestamp = NoTimestamp

// legacyRecord is one record of a message set, as a message carries it.
type legacyRecord struct {
	key, value []byte
	// timestamp is the record's timestamp, or noTimestamp for a message of
	// the first format, which carries none.
	timestamp int64
}

// crcTableIEEE is used for the checksum of a message, a CRC-32 over the
// bytes after the checksum's field. The formats before batches name the same
// algorithm CRC32C does for batches.
var crcTableIEEE = crc32.MakeTable(crc32.IEEE)

// ParseMessageSets parses the message set a producer sent into batches, one
// per message: a message that holds its record alone makes a batch of one,
// and a compressed message makes one of the records it compresses, with the
// codec it was compressed with.
//
// The batches' first record is at offset zero and the records follow one
// another: a broker assigns a log's offsets itself, and the offsets a
// producer writes into a message set mean nothing to it. A message of the
// second format gives its records their timestamps, which the batch carries
// as the producer's; one of the first gives none, and its batch has none
// either.
func ParseMessageSets(data []byte) ([]*Batch, error) {
	var batches []*Batch
	for len(data) > 0 {
		batch, rest, err := parseFirstMessageSet(data)
		if err != nil {
			return nil, err
		}
		batches = append(batches, batch)
		data = rest
	}
	return batches, nil
}

// parseFirstMessageSet parses the message at the start of data, where more
// may follow, into a batch of the records it holds.
func parseFirstMessageSet(data []byte) (*Batch, []byte, error) {
	if len(data) < messageSetLen {
		return nil, nil, corruptf("%d bytes is shorter than the %d bytes of a message set entry", len(data), messageSetLen)
	}
	size := int(int32(binary.BigEndian.Uint32(data[8:])))
	if size < 0 {
		return nil, nil, corruptf("message size %d is negative", size)
	}
	end := messageSetLen + size
	if end > len(data) {
		return nil, nil, corruptf("message of %d bytes exceeds the %d bytes left", size, len(data)-messageSetLen)
	}
	records, codec, err := messageRecords(data[messageSetLen:end])
	if err != nil {
		return nil, nil, err
	}

	builder := NewBuilder().SetTimestampType(CreateTime)
	if codec != None {
		builder = builder.SetCompression(codec)
	}
	base := noTimestamp
	for i, r := range records {
		delta := int64(0)
		if r.timestamp != noTimestamp {
			if base == noTimestamp {
				base = r.timestamp
			}
			delta = r.timestamp - base
		}
		builder = builder.Add(int32(i), delta, r.key, r.value, nil)
	}
	batch, err := builder.Build(0, base)
	if err != nil {
		return nil, nil, err
	}
	return batch, data[messageSetLen+size:], nil
}

// messageRecords returns the records a message holds, with the codec its
// attributes name. A message that is not compressed holds the one record it
// carries; a compressed one holds a message set, which is read and may not
// compress its own messages.
func messageRecords(message []byte) ([]legacyRecord, Codec, error) {
	if len(message) < messageFixedLen0 {
		return nil, None, corruptf("%d bytes is shorter than the %d bytes of a message", len(message), messageFixedLen0)
	}
	stored := binary.BigEndian.Uint32(message[offMessageCRC:])
	computed := crc32.Checksum(message[4:], crcTableIEEE)
	if stored != computed {
		return nil, None, fmt.Errorf("%w: the message stores %#08x and its bytes sum to %#08x", ErrCRCMismatch, stored, computed)
	}
	if version := message[offMessageMagic]; version != 0 && version != 1 {
		return nil, None, corruptf("message format version %d is neither 0 nor 1", version)
	}

	timestamp := noTimestamp
	pos := messageFixedLen0
	if message[offMessageMagic] == 1 {
		if len(message) < messageFixedLen1 {
			return nil, None, corruptf("%d bytes is shorter than the %d bytes of a message of the second format", len(message), messageFixedLen1)
		}
		timestamp = int64(binary.BigEndian.Uint64(message[offMessageTimestamp:]))
		pos = messageFixedLen1
	}
	key, pos, err := messageField(message, pos)
	if err != nil {
		return nil, None, err
	}
	value, pos, err := messageField(message, pos)
	if err != nil {
		return nil, None, err
	}
	if pos != len(message) {
		return nil, None, corruptf("message has %d bytes more than its size declares", len(message)-pos)
	}

	codec := Codec(message[offMessageAttributes] & 0x7)
	if !codec.Valid() {
		return nil, None, fmt.Errorf("%w: %d", ErrUnknownCodec, int8(codec))
	}
	if codec == None {
		return []legacyRecord{{key: key, value: value, timestamp: timestamp}}, codec, nil
	}
	payload, err := decompress(value, codec, DefaultMaxDecodedBytes)
	if err != nil {
		return nil, None, err
	}
	inner, err := setMessageRecords(payload)
	if err != nil {
		return nil, None, err
	}
	if len(inner) == 0 {
		return nil, None, corruptf("compressed message holds no records")
	}
	return inner, codec, nil
}

// setMessageRecords walks the messages of the message set a compressed
// message holds, in order. Its messages carry no codec of their own, and
// their offsets are relative where the format makes them so, which the batch
// they become renumbers in any case.
func setMessageRecords(data []byte) ([]legacyRecord, error) {
	var records []legacyRecord
	for len(data) > 0 {
		if len(data) < messageSetLen {
			return nil, corruptf("%d bytes is shorter than the %d bytes of a message set entry", len(data), messageSetLen)
		}
		size := int(int32(binary.BigEndian.Uint32(data[8:])))
		if size < 0 {
			return nil, corruptf("message size %d is negative", size)
		}
		end := messageSetLen + size
		if end > len(data) {
			return nil, corruptf("message of %d bytes exceeds the %d bytes left", size, len(data)-messageSetLen)
		}
		message := data[messageSetLen:end]
		data = data[end:]

		if len(message) < messageFixedLen0 {
			return nil, corruptf("%d bytes is shorter than the %d bytes of a message", len(message), messageFixedLen0)
		}
		stored := binary.BigEndian.Uint32(message[offMessageCRC:])
		computed := crc32.Checksum(message[4:], crcTableIEEE)
		if stored != computed {
			return nil, fmt.Errorf("%w: the message stores %#08x and its bytes sum to %#08x", ErrCRCMismatch, stored, computed)
		}
		if Codec(message[offMessageAttributes]&0x7) != None {
			return nil, corruptf("a message within a compressed message is compressed itself")
		}

		timestamp := noTimestamp
		pos := messageFixedLen0
		if message[offMessageMagic] == 1 {
			if len(message) < messageFixedLen1 {
				return nil, corruptf("%d bytes is shorter than the %d bytes of a message of the second format", len(message), messageFixedLen1)
			}
			timestamp = int64(binary.BigEndian.Uint64(message[offMessageTimestamp:]))
			pos = messageFixedLen1
		}
		key, pos, err := messageField(message, pos)
		if err != nil {
			return nil, err
		}
		value, pos, err := messageField(message, pos)
		if err != nil {
			return nil, err
		}
		if pos != len(message) {
			return nil, corruptf("message has %d bytes more than its size declares", len(message)-pos)
		}
		records = append(records, legacyRecord{key: key, value: value, timestamp: timestamp})
	}
	return records, nil
}

// messageField reads the length-prefixed field of a message at pos, and
// returns it with what follows. A length of -1 is a null field.
func messageField(message []byte, pos int) ([]byte, int, error) {
	if pos+4 > len(message) {
		return nil, 0, corruptf("message ends in a field's length")
	}
	n := int(int32(binary.BigEndian.Uint32(message[pos:])))
	pos += 4
	switch {
	case n < 0:
		return nil, pos, nil
	case pos+n > len(message):
		return nil, 0, corruptf("field of %d bytes exceeds the %d bytes left", n, len(message)-pos)
	}
	return message[pos : pos+n : pos+n], pos + n, nil
}

// AppendMessageSets appends the records of the batches to dst as a message
// set, in the format the magic names: 0 for the first, which carries no
// timestamp, and 1 for the second. A consumer that reads the format is
// handed what a producer of it would have written.
//
// The records are written uncompressed, whatever they are kept as. A
// record's headers are left out, for the formats have none of them, and so
// are the records of a control batch, which are markers and not messages.
func AppendMessageSets(dst []byte, batches []*Batch, magic byte) ([]byte, error) {
	switch magic {
	case 0, 1:
	default:
		return nil, corruptf("message format version %d is neither 0 nor 1", magic)
	}
	for _, b := range batches {
		if b.Attributes().Control() {
			continue
		}
		records, err := b.Records()
		if err != nil {
			return nil, err
		}
		appendTime := b.Attributes().TimestampType() == LogAppendTime
		for _, r := range records {
			timestamp := r.Timestamp
			attributes := byte(0)
			if appendTime {
				timestamp = b.MaxTimestamp()
				attributes = legacyTimestampTypeBit
			}
			dst = appendMessage(dst, magic, r.Offset, timestamp, attributes, r.Key, r.Value)
		}
	}
	return dst, nil
}

// appendMessage appends one message to dst: the offset it sits at and its
// size, then the record.
func appendMessage(dst []byte, magic byte, offset, timestamp int64, attributes byte, key, value []byte) []byte {
	keyLen, valueLen := int32(-1), int32(-1)
	if key != nil {
		keyLen = int32(len(key))
	}
	if value != nil {
		valueLen = int32(len(value))
	}
	size := messageFixedLen0
	if magic == 1 {
		size += 8
	}
	size += 4 + len(key) + 4 + len(value)

	dst = binary.BigEndian.AppendUint64(dst, uint64(offset))
	set := len(dst)
	dst = binary.BigEndian.AppendUint32(dst, 0) // The size, once the message is written.
	crc := len(dst)
	dst = binary.BigEndian.AppendUint32(dst, 0) // The checksum covers every byte after it.
	dst = append(dst, magic, attributes)
	if magic == 1 {
		dst = binary.BigEndian.AppendUint64(dst, uint64(timestamp))
	}
	dst = binary.BigEndian.AppendUint32(dst, uint32(keyLen))
	dst = append(dst, key...)
	dst = binary.BigEndian.AppendUint32(dst, uint32(valueLen))
	dst = append(dst, value...)
	binary.BigEndian.PutUint32(dst[set:], uint32(size))
	binary.BigEndian.PutUint32(dst[crc:], crc32.Checksum(dst[crc+4:], crcTableIEEE))
	return dst
}
