package encoding

import (
	"encoding/base64"
	"encoding/json/v2"
	"fmt"

	"github.com/quintans/faults"
)

// Base64 is a []byte base64 encoded value.
type Base64 []byte

// MarshalJSON returns m as a base64 encoding of m.
func (m Base64) MarshalJSON() ([]byte, error) {
	return json.Marshal([]byte(m), json.FormatNilSliceAsNull(true))
}

// UnmarshalJSON sets *m to a decoded base64.
func (m *Base64) UnmarshalJSON(data []byte) error {
	if m == nil {
		return faults.New("util.Base64: UnmarshalJSON on nil pointer")
	}
	var value *string
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	if value == nil {
		*m = nil
		return nil
	}
	decoded, err := ParseBase64(*value)
	if err != nil {
		return err
	}
	*m = decoded
	return nil
}

var (
	_ json.Marshaler   = (*Base64)(nil)
	_ json.Unmarshaler = (*Base64)(nil)
)

func (m Base64) String() string {
	if m == nil {
		return ""
	}
	return base64.StdEncoding.EncodeToString(m)
}

func (m Base64) AsString() string {
	if m == nil {
		return ""
	}
	return string(m)
}

func ParseBase64(data string) (Base64, error) {
	decoded, err := base64.StdEncoding.DecodeString(data)
	if err != nil {
		return nil, faults.Errorf("util.Base64: decode error: %w", err)
	}
	return Base64(decoded), nil
}

var _ fmt.Stringer = (*Base64)(nil)
