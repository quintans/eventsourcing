//go:build unit

package jsoncodec

import (
	"testing"

	"github.com/google/uuid"
	jsoniter "github.com/json-iterator/go"
	"github.com/quintans/eventsourcing"
	"github.com/stretchr/testify/require"
)

type Foo struct {
	eventsourcing.RootAggregate[uuid.UUID]

	firstName string
	Code      int
}

func (*Foo) GetKind() eventsourcing.Kind {
	return "foo"
}

func TestEncode(t *testing.T) {
	reg := eventsourcing.NewRegistry()
	f := &Foo{
		RootAggregate: reg.NewRootAggregate(uuid.New()),
		firstName:     "Paulo",
	}

	c := New[uuid.UUID]()
	b, err := c.Encode(f)
	require.NoError(t, err)
	require.Equal(t, `{"firstName":"Paulo","code":0}`, string(b))
}

func TestDecodeExistingEvent(t *testing.T) {
	c := New[uuid.UUID]()
	c.RegisterFactory("foo", func(id uuid.UUID) eventsourcing.Kinder {
		return &Foo{RootAggregate: eventsourcing.NewRegistry().NewRootAggregate(id)}
	})
	id := uuid.New()
	meta := eventsourcing.DecoderMeta[uuid.UUID]{Kind: "foo", AggregateID: id}
	v, err := c.Decode([]byte(`{"firstName":"Paulo","code":7}`), meta)
	require.NoError(t, err)
	require.Equal(t, id, v.(*Foo).GetID())
	require.Equal(t, "Paulo", v.(*Foo).firstName)
	require.Equal(t, 7, v.(*Foo).Code)
}

type tagged struct {
	Name   string `json:"full_name"`
	Hidden string `json:"-"`
	Other  int    `json:",omitempty"`
	plain  string
	_skip  string
}

func (tagged) GetKind() eventsourcing.Kind {
	return "tagged"
}

func TestFieldNaming(t *testing.T) {
	c := New[uuid.UUID]()
	b, err := c.Encode(tagged{Name: "n", Hidden: "h", Other: 3, plain: "p", _skip: "x"})
	require.NoError(t, err)
	require.Equal(t, `{"full_name":"n","other":3,"plain":"p"}`, string(b))
}

func TestCodecDoesNotChangeTheGlobalJSONConfiguration(t *testing.T) {
	b, err := jsoniter.Marshal(tagged{Name: "n", plain: "p"})
	require.NoError(t, err)
	require.Equal(t, `{"full_name":"n"}`, string(b), "private fields are only included by the codec")
}
