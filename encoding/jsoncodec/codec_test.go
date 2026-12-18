//go:build unit

package jsoncodec

import (
	"testing"

	"github.com/google/uuid"
	"github.com/quintans/eventsourcing"
	"github.com/stretchr/testify/require"
)

type Foo struct {
	eventsourcing.RootAggregate[uuid.UUID]

	FirstName string `json:"firstName"`
	private   string
	Code      int `json:"code"`
}

func (*Foo) GetKind() eventsourcing.Kind {
	return "foo"
}

func TestEncode(t *testing.T) {
	reg := eventsourcing.NewRegistry()
	f := &Foo{
		RootAggregate: eventsourcing.NewRootAggregate(reg, uuid.New()),
		FirstName:     "Paulo",
		private:       "not persisted",
	}

	c := New[uuid.UUID]()
	b, err := c.Encode(f)
	require.NoError(t, err)
	require.Equal(t, `{"firstName":"Paulo","code":0}`, string(b))
}

func TestDecodeExistingEvent(t *testing.T) {
	c := New[uuid.UUID]()
	c.RegisterFactory("foo", func(id uuid.UUID) eventsourcing.Kinder {
		return &Foo{RootAggregate: eventsourcing.NewRootAggregate(eventsourcing.NewRegistry(), id)}
	})
	id := uuid.New()
	meta := eventsourcing.DecoderMeta[uuid.UUID]{Kind: "foo", AggregateID: id}
	v, err := c.Decode([]byte(`{"firstName":"Paulo","code":7}`), meta)
	require.NoError(t, err)
	require.Equal(t, id, v.(*Foo).GetID())
	require.Equal(t, "Paulo", v.(*Foo).FirstName)
	require.Equal(t, 7, v.(*Foo).Code)
	_, err = c.Decode([]byte(`{"code":1,"code":2}`), meta)
	require.Error(t, err)
}
