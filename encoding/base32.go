package encoding

import (
	"encoding/base32"
	"encoding/binary"
	"errors"

	"github.com/quintans/faults"
)

const (
	ByteSize = 8
	// Encoding follows Crockford's Base 32 https://www.crockford.com/base32.html
	Encoding = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
)

var ErrInvalidString = errors.New("String contains invalid characters")

func I64tob(val uint64) []byte {
	r := make([]byte, 8)
	binary.BigEndian.PutUint64(r, val)
	return r
}

func Btoi64(val []byte) uint64 {
	return binary.BigEndian.Uint64(val)
}

func I32tob(val uint32) []byte {
	r := make([]byte, 4)
	binary.BigEndian.PutUint32(r, val)
	return r
}

func Btoi32(val []byte) uint32 {
	return binary.BigEndian.Uint32(val)
}

func I16tob(val uint16) []byte {
	r := make([]byte, 2)
	binary.BigEndian.PutUint16(r, val)
	return r
}

func Btoi16(val []byte) uint16 {
	return binary.BigEndian.Uint16(val)
}

var crockford = base32.NewEncoding(Encoding).WithPadding(base32.NoPadding)

func MarshalBase32(a []byte) string {
	return crockford.EncodeToString(a)
}

func UnmarshalBase32(encoded string) ([]byte, error) {
	decoded, err := crockford.DecodeString(encoded)
	// Reject truncated input, ignored newlines and nonzero padding bits.
	if err != nil || MarshalBase32(decoded) != encoded {
		return nil, faults.Wrap(ErrInvalidString)
	}
	return decoded, nil
}
