//go:build unit

package jsoncodec

import (
	"errors"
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

type created struct{ Name string }

func (*created) GetKind() eventsourcing.Kind { return "created" }

type createdV2 struct{ First string }

func (*createdV2) GetKind() eventsourcing.Kind { return "created_v2" }

// closed is handled as a value
type closed struct{ reason string }

func (closed) GetKind() eventsourcing.Kind { return "closed" }

type unnamed struct{}

func (unnamed) GetKind() eventsourcing.Kind { return "" }

func newFoo(id uuid.UUID) *Foo {
	return &Foo{RootAggregate: eventsourcing.NewRegistry().NewRootAggregate(id)}
}

func decode(t *testing.T, c *Codec[uuid.UUID], kind eventsourcing.Kind, data string) eventsourcing.Kinder {
	t.Helper()
	v, err := c.Decode([]byte(data), eventsourcing.DecoderMeta[uuid.UUID]{Kind: kind})
	require.NoError(t, err)
	return v
}

func TestRegisterEvent(t *testing.T) {
	c := New[uuid.UUID]()
	c.RegisterEvent[*created]()
	c.RegisterEvent[closed]()

	first := decode(t, c, "created", `{"name":"Paulo"}`)
	require.Equal(t, &created{Name: "Paulo"}, first)
	require.Equal(t, &created{}, decode(t, c, "created", `{}`), "nothing is shared between events")
	require.Equal(t, &created{Name: "Paulo"}, first)
	require.Equal(t, &created{}, decode(t, c, "created", ""))
	require.Equal(t, &created{}, decode(t, c, "created", "null"))

	require.Equal(t, closed{reason: "fraud"}, decode(t, c, "closed", `{"reason":"fraud"}`))
	require.Equal(t, closed{}, decode(t, c, "closed", `{}`))
	require.Equal(t, closed{}, decode(t, c, "closed", ""))
}

func TestDecodedEventsReachTheirHandlers(t *testing.T) {
	c := New[uuid.UUID]()
	c.RegisterEvent[*created]()
	c.RegisterEvent[closed]()

	var name, reason string
	reg := eventsourcing.NewRegistry()
	reg.EventHandler(func(e *created) { name = e.Name })
	reg.EventHandler(func(e closed) { reason = e.reason })
	root := reg.NewRootAggregate(uuid.New())
	require.NoError(t, root.HandleEvent(decode(t, c, "created", `{"name":"Paulo"}`)))
	require.NoError(t, root.HandleEvent(decode(t, c, "closed", `{"reason":"fraud"}`)))
	require.Equal(t, "Paulo", name)
	require.Equal(t, "fraud", reason)
}

func TestRegisterAggregate(t *testing.T) {
	c := New[uuid.UUID]()
	c.RegisterAggregate(newFoo)

	id := uuid.New()
	for _, data := range []string{"", `{"firstName":"Paulo","code":7}`} {
		v, err := c.Decode([]byte(data), eventsourcing.DecoderMeta[uuid.UUID]{Kind: "foo", AggregateID: id})
		require.NoError(t, err)
		require.Equal(t, id, v.(*Foo).GetID())
		if data != "" {
			require.Equal(t, "Paulo", v.(*Foo).firstName)
		}
	}
}

func TestUpcast(t *testing.T) {
	c := New[uuid.UUID]()
	c.RegisterEvent[*created]()
	c.RegisterEvent[*createdV2]()
	c.RegisterEvent[closed]()
	errNoName := errors.New("no name")
	c.Upcast(func(e *created) (*createdV2, error) {
		if e.Name == "" {
			return nil, errNoName
		}
		return &createdV2{First: e.Name}, nil
	})
	// chained, from a pointer to a value
	c.Upcast(func(e *createdV2) (closed, error) { return closed{reason: e.First}, nil })

	require.Equal(t, closed{reason: "Paulo"}, decode(t, c, "created", `{"name":"Paulo"}`))
	require.Equal(t, closed{reason: "Paulo"}, decode(t, c, "created_v2", `{"first":"Paulo"}`))

	_, err := c.Decode([]byte(`{}`), eventsourcing.DecoderMeta[uuid.UUID]{Kind: "created"})
	require.ErrorIs(t, err, errNoName)
}

func TestUpcastOfAnotherType(t *testing.T) {
	c := New[uuid.UUID]()
	c.RegisterFactory("created", func(uuid.UUID) eventsourcing.Kinder { return &createdV2{} })
	c.Upcast(func(*created) (*createdV2, error) { return &createdV2{}, nil })

	_, err := c.Decode([]byte(`{}`), eventsourcing.DecoderMeta[uuid.UUID]{Kind: "created"})
	require.ErrorContains(t, err, "expects *jsoncodec.created but kind 'created' is registered with *jsoncodec.createdV2")
}

func TestWrongRegistrationsPanic(t *testing.T) {
	c := New[uuid.UUID]()
	c.RegisterEvent[*created]()
	c.RegisterAggregate(newFoo)
	toV2 := func(*created) (*createdV2, error) { return &createdV2{}, nil }
	c.Upcast(toV2)

	for name, tt := range map[string]struct {
		register func()
		message  string
	}{
		"event twice":        {func() { c.RegisterEvent[*created]() }, "jsoncodec: kind 'created' is already registered"},
		"aggregate twice":    {func() { c.RegisterAggregate(newFoo) }, "jsoncodec: kind 'foo' is already registered"},
		"empty kind":         {func() { c.RegisterEvent[unnamed]() }, "jsoncodec: a kind cannot be empty"},
		"interface":          {func() { c.RegisterEvent[eventsourcing.Kinder]() }, "jsoncodec: eventsourcing.Kinder is an interface, which has no kind of its own"},
		"upcast twice":       {func() { c.Upcast(toV2) }, "jsoncodec: kind 'created' already has an upcaster"},
		"upcast to the same": {func() { c.Upcast(func(e closed) (*closed, error) { return &e, nil }) }, "jsoncodec: upcast of jsoncodec.closed to *jsoncodec.closed with the same kind 'closed'"},
	} {
		t.Run(name, func(t *testing.T) { require.PanicsWithValue(t, tt.message, tt.register) })
	}
}
