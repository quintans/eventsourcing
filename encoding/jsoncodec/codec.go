package jsoncodec

import (
	"fmt"
	"reflect"
	"strings"
	"unicode"

	jsoniter "github.com/json-iterator/go"
	"github.com/quintans/faults"

	"github.com/quintans/eventsourcing"
)

// api is the JSON configuration of the codec. It is private to the codec,
// so importing this package does not change how the rest of the program encodes JSON.
var api = newAPI()

func newAPI() jsoniter.API {
	// the same configuration as jsoniter.ConfigDefault
	a := jsoniter.Config{EscapeHTML: true}.Froze()
	a.RegisterExtension(&privateFieldsExtension{})
	a.RegisterExtension(&lowerFirstExtension{})
	return a
}

// privateFieldsExtension includes the unexported fields, so that the state of an aggregate does not have to be exported.
// Fields starting with an underscore are left out.
type privateFieldsExtension struct {
	jsoniter.DummyExtension
}

func (*privateFieldsExtension) UpdateStructDescriptor(sd *jsoniter.StructDescriptor) {
	for _, binding := range sd.Fields {
		name := binding.Field.Name()
		if !unicode.IsLower(rune(name[0])) {
			continue
		}
		names := []string{name}
		if _, hasTag := binding.Field.Tag().Lookup("json"); hasTag {
			// a tagged private field is left out
			names = []string{}
		}
		binding.FromNames = names
		binding.ToNames = names
	}
}

// lowerFirstExtension names the exported fields without a name in the json tag by lowering their first letter.
type lowerFirstExtension struct {
	jsoniter.DummyExtension
}

func (*lowerFirstExtension) UpdateStructDescriptor(sd *jsoniter.StructDescriptor) {
	for _, binding := range sd.Fields {
		name := binding.Field.Name()
		if unicode.IsLower(rune(name[0])) || name[0] == '_' {
			continue
		}
		if tag, hasTag := binding.Field.Tag().Lookup("json"); hasTag {
			// hidden or explicitly named
			if tagName, _, _ := strings.Cut(tag, ","); tagName != "" {
				continue
			}
		}
		names := []string{string(unicode.ToLower(rune(name[0]))) + name[1:]}
		binding.ToNames = names
		binding.FromNames = names
	}
}

type (
	Factory[K eventsourcing.ID] func(id K) eventsourcing.Kinder
	Upcaster                    func(t eventsourcing.Kinder) (eventsourcing.Kinder, error)
)

// target creates what the JSON is decoded into, and a function that returns the decoded value.
// They are not the same when the value is not a pointer.
type target[K eventsourcing.ID] func(id K) (ptr any, value func() eventsourcing.Kinder)

func New[K eventsourcing.ID]() *Codec[K] {
	return &Codec[K]{
		targets:   map[eventsourcing.Kind]target[K]{},
		upcasters: map[eventsourcing.Kind]Upcaster{},
	}
}

// Codec encodes aggregates and events as JSON.
// To be decoded, a kind has to be registered. Register all of them before using the codec.
type Codec[K eventsourcing.ID] struct {
	targets   map[eventsourcing.Kind]target[K]
	upcasters map[eventsourcing.Kind]Upcaster
}

// RegisterEvent registers an event under the kind returned by its GetKind method, which must not depend on the state
// of the event. E is the type that the event handler of the aggregate receives, either a pointer or a value:
//
//	codec.RegisterEvent[*MoneyDeposited]()
//
// It panics if the kind is empty or already registered, or if E is an interface.
func (j *Codec[K]) RegisterEvent[E eventsourcing.Kinder]() {
	j.register(kindOf[E](), func(K) (any, func() eventsourcing.Kinder) {
		e := newValue[E]()
		if reflect.TypeFor[E]().Kind() == reflect.Pointer {
			return e, func() eventsourcing.Kinder { return e }
		}
		return &e, func() eventsourcing.Kinder { return e }
	})
}

// RegisterAggregate registers an aggregate under the kind returned by its GetKind method, which must not depend on the
// state of the aggregate. The factory creates an aggregate without state:
//
//	codec.RegisterAggregate(DehydratedAccount)
//
// It panics if the kind is empty or already registered.
func (j *Codec[K]) RegisterAggregate[A eventsourcing.Aggregater[K]](factory func(id K) A) {
	var zero K
	j.register(factory(zero).GetKind(), func(id K) (any, func() eventsourcing.Kinder) {
		a := factory(id)
		return a, func() eventsourcing.Kinder { return a }
	})
}

// Upcast registers the conversion of an old event, or of the snapshot of an old aggregate, into a newer one of another
// kind. Conversions are chained. Both kinds have to be registered as well, to decode what was saved with them:
//
//	codec.Upcast(func(old *AccountCreated) (*AccountCreatedV2, error) { ... })
//
// It panics if From already has a conversion, or if both have the same kind.
func (j *Codec[K]) Upcast[From, To eventsourcing.Kinder](convert func(From) (To, error)) {
	from, to := kindOf[From](), kindOf[To]()
	if from == to {
		panic(fmt.Sprintf("jsoncodec: upcast of %v to %v with the same kind '%s'", reflect.TypeFor[From](), reflect.TypeFor[To](), from))
	}
	if _, ok := j.upcasters[from]; ok {
		panic(fmt.Sprintf("jsoncodec: kind '%s' already has an upcaster", from))
	}
	j.RegisterUpcaster(from, func(t eventsourcing.Kinder) (eventsourcing.Kinder, error) {
		old, ok := t.(From)
		if !ok {
			return nil, faults.Errorf("the upcaster expects %v but kind '%s' is registered with %T", reflect.TypeFor[From](), from, t)
		}
		converted, err := convert(old)
		if err != nil {
			return nil, err
		}
		return converted, nil
	})
}

func (j *Codec[K]) register(kind eventsourcing.Kind, t target[K]) {
	if kind == "" {
		panic("jsoncodec: a kind cannot be empty")
	}
	if _, ok := j.targets[kind]; ok {
		panic(fmt.Sprintf("jsoncodec: kind '%s' is already registered", kind))
	}
	j.targets[kind] = t
}

func kindOf[T eventsourcing.Kinder]() eventsourcing.Kind {
	if t := reflect.TypeFor[T](); t.Kind() == reflect.Interface {
		panic(fmt.Sprintf("jsoncodec: %v is an interface, which has no kind of its own", t))
	}
	return newValue[T]().GetKind()
}

// newValue returns the zero value of T or, if T is a pointer, a pointer to a zero value.
func newValue[T any]() T {
	if t := reflect.TypeFor[T](); t.Kind() == reflect.Pointer {
		return reflect.New(t.Elem()).Interface().(T)
	}
	var zero T
	return zero
}

// RegisterFactory registers the function that creates the value to decode a kind into, replacing the existing one.
// The value must be a pointer. Prefer [Codec.RegisterEvent] and [Codec.RegisterAggregate], unless the kind
// is not the one of the type.
func (j *Codec[K]) RegisterFactory(kind eventsourcing.Kind, factory Factory[K]) {
	j.targets[kind] = func(id K) (any, func() eventsourcing.Kinder) {
		v := factory(id)
		return v, func() eventsourcing.Kinder { return v }
	}
}

// RegisterUpcaster registers the conversion of the values of a kind, replacing the existing one.
// Prefer [Codec.Upcast], unless the kind is not the one of the type.
func (j *Codec[K]) RegisterUpcaster(kind eventsourcing.Kind, upcaster Upcaster) {
	j.upcasters[kind] = upcaster
}

func (Codec[K]) Encode(v eventsourcing.Kinder) ([]byte, error) {
	b, err := api.Marshal(v)
	return b, faults.Wrap(err)
}

func (j Codec[K]) Decode(data []byte, meta eventsourcing.DecoderMeta[K]) (eventsourcing.Kinder, error) {
	newTarget := j.targets[meta.Kind]
	if newTarget == nil {
		return nil, faults.Errorf("no factory registered for kind '%s'", meta.Kind)
	}

	ptr, value := newTarget(meta.AggregateID)

	if len(data) == 0 {
		return value(), nil
	}

	err := api.Unmarshal(data, ptr)
	if err != nil {
		return nil, faults.Wrap(err)
	}

	decoded := value()
	k := meta.Kind
	upcaster := j.upcasters[k]
	for upcaster != nil {
		decoded, err = upcaster(decoded)
		if err != nil {
			return nil, faults.Errorf("failed to apply '%s' upcast: %w", k, err)
		}
		k = decoded.GetKind()
		upcaster = j.upcasters[k]
	}

	return decoded, nil
}
