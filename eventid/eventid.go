package eventid

import (
	"crypto/rand"
	"database/sql/driver"
	"encoding/json/v2"
	"errors"
	"time"

	"github.com/quintans/faults"

	"github.com/oklog/ulid/v2"
)

const (
	encodedStringSize = 26
)

var (
	ErrInvalidStringSize = errors.New("string size should be 26")
	Zero                 EventID
)

// Max is later than any other ID.
var Max = func() EventID {
	var e EventID
	for i := range e.u {
		e.u[i] = 0xFF
	}
	return e
}()

type EventID struct {
	u ulid.ULID
}

// entropyFactory does not use the clock as a seed, because IDs generated at the same time would be equal.
func entropyFactory() *ulid.MonotonicEntropy {
	return ulid.Monotonic(rand.Reader, 0)
}

func New() EventID {
	return EventID{ulid.Make()}
}

func NewWithTime(t time.Time) EventID {
	entropy := entropyFactory()
	id, err := ulid.New(ulid.Timestamp(t), entropy)
	if err != nil {
		panic(err)
	}
	return EventID{id}
}

func NewAfterTime(t time.Time) EventID {
	t = afterPlus1ms(t)

	return NewWithTime(t)
}

func TimeOnly(t time.Time) EventID {
	var id ulid.ULID
	_ = id.SetTime(ulid.Timestamp(t))
	return EventID{u: id}
}

func (e EventID) String() string {
	if e == Zero {
		return ""
	}

	return e.u.String()
}

func (e EventID) IsZero() bool {
	return e == Zero
}

func Parse(encoded string) (EventID, error) {
	if encoded == "" {
		return Zero, nil
	}

	if len(encoded) != encodedStringSize {
		return EventID{}, faults.Errorf("unable to parse event ID '%s'[size=%d]: %w", encoded, len(encoded), ErrInvalidStringSize)
	}
	// the lenient parser accepts any character, turning garbage into a valid looking ID
	u, err := ulid.ParseStrict(encoded)
	if err != nil {
		return EventID{}, faults.Errorf("unable to parse event ID '%s': %w", encoded, err)
	}

	return EventID{u}, nil
}

func (e EventID) Time() time.Time {
	return ulid.Time(e.u.Time())
}

func (e EventID) OffsetTime(offset time.Duration) EventID {
	ut := e.u.Time()
	t := ulid.Time(ut)
	t = t.Add(offset)
	other := ulid.ULID{}
	_ = other.SetTime(ulid.Timestamp(t))
	_ = other.SetEntropy(e.u.Entropy())
	return EventID{other}
}

// Compare returns an integer comparing id and other lexicographically.
// The result will be 0 if e==other, -1 if e < other, and +1 if e > other.
func (e EventID) Compare(other EventID) int {
	return e.u.Compare(other.u)
}

func (e EventID) MarshalJSON() ([]byte, error) {
	encoded := `"` + e.String() + `"`
	return []byte(encoded), nil
}

func (e *EventID) UnmarshalJSON(data []byte) error {
	if e == nil {
		return faults.New("eventid.UnmarshalJSON: UnmarshalJSON on nil pointer")
	}
	var value string
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	decoded, err := Parse(value)
	if err != nil {
		return faults.Errorf("decode error: %w", err)
	}

	*e = decoded
	return nil
}

func (e *EventID) Scan(value any) error {
	if value == nil {
		*e = Zero
		return nil
	}

	switch s := value.(type) {
	case string:
		eID, err := Parse(s)
		if err != nil {
			return err
		}
		*e = eID
	case []byte:
		eID, err := Parse(string(s))
		if err != nil {
			return err
		}
		*e = eID
	default:
		return faults.Errorf("eventid.Scan: unsupported type %T", value)
	}
	return nil
}

func (e EventID) Value() (driver.Value, error) {
	return e.String(), nil
}

type Generator struct {
	entropy *ulid.MonotonicEntropy
	after   time.Time
}

func NewGeneratorNow() *Generator {
	now := time.Now()
	return &Generator{
		// beware that entropy isn't safe for concurrent use.
		entropy: entropyFactory(),
		after:   now,
	}
}

// NewGenerator generates EventIDs with time.Now().
// If due to clock skews, time.Now() <= t + 1ms, then the time used will be t + 1ms.
func NewGenerator(t time.Time) *Generator {
	return &Generator{
		// beware that entropy isn't safe for concurrent use.
		entropy: entropyFactory(),
		after:   t.Add(time.Millisecond),
	}
}

func (s *Generator) NewID() EventID {
	t := time.Now()
	if t.Before(s.after) {
		t = s.after
	}
	id, err := ulid.New(ulid.Timestamp(t), s.entropy)
	if err != nil {
		panic(err)
	}
	return EventID{id}
}

func afterPlus1ms(last time.Time) time.Time {
	now := time.Now()
	// due to clock skews, 't' can be less or equal than the last update
	// so we make sure that it will be at least 1ms after.
	if now.UnixMilli() <= last.UnixMilli() {
		now = last.Add(time.Millisecond)
	}
	// we only need millisecond precision
	now = now.Truncate(time.Millisecond)
	return now
}
