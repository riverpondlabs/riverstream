package record

// Codec is a record batch compression codec, stored in the low three bits of
// the batch attributes.
type Codec int8

// The compression codecs a batch can use.
const (
	None   Codec = 0
	Gzip   Codec = 1
	Snappy Codec = 2
	LZ4    Codec = 3
	Zstd   Codec = 4
)

// Valid reports whether c is a codec this package knows.
func (c Codec) Valid() bool {
	return c >= None && c <= Zstd
}

func (c Codec) String() string {
	switch c {
	case None:
		return "none"
	case Gzip:
		return "gzip"
	case Snappy:
		return "snappy"
	case LZ4:
		return "lz4"
	case Zstd:
		return "zstd"
	default:
		return "unknown"
	}
}

// TimestampType says who set a batch's timestamps: the producer, or the log
// when it appended the batch.
type TimestampType int8

// The two timestamp types.
const (
	// CreateTime means the producer stamped each record.
	CreateTime TimestampType = 0
	// LogAppendTime means the log stamped every record with the time it
	// appended the batch.
	LogAppendTime TimestampType = 1
)

func (t TimestampType) String() string {
	if t == LogAppendTime {
		return "log-append-time"
	}
	return "create-time"
}

// Attributes is the 16-bit attribute field of a record batch.
type Attributes int16

// The bits of the attribute field. Bits 6 and up are reserved for formats
// this package does not interpret, such as a transaction marker's delete
// horizon.
const (
	codecMask        Attributes = 0x7
	timestampTypeBit Attributes = 0x8
	transactionalBit Attributes = 0x10
	controlBit       Attributes = 0x20
	reservedAttrMask            = ^Attributes(0x3f)
)

// Codec returns the codec the records of the batch are compressed with.
func (a Attributes) Codec() Codec {
	return Codec(a & codecMask)
}

// TimestampType returns who set the batch's timestamps.
func (a Attributes) TimestampType() TimestampType {
	if a&timestampTypeBit != 0 {
		return LogAppendTime
	}
	return CreateTime
}

// Transactional reports whether the batch is part of a transaction.
func (a Attributes) Transactional() bool {
	return a&transactionalBit != 0
}

// Control reports whether the batch is a control batch: a marker the log
// writes between records, such as a transaction marker.
func (a Attributes) Control() bool {
	return a&controlBit != 0
}

// Reserved reports whether the batch sets an attribute bit this package does
// not know. Such a batch cannot be interpreted reliably.
func (a Attributes) Reserved() bool {
	return a&reservedAttrMask != 0
}

// WithCodec returns the attributes with c as their codec.
func (a Attributes) WithCodec(c Codec) Attributes {
	return a&^codecMask | Attributes(c)
}

// WithTimestampType returns the attributes with t as their timestamp type.
func (a Attributes) WithTimestampType(t TimestampType) Attributes {
	if t == LogAppendTime {
		return a | timestampTypeBit
	}
	return a &^ timestampTypeBit
}
