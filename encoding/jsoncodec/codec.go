package jsoncodec

import (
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

func New[K eventsourcing.ID]() *Codec[K] {
	return &Codec[K]{
		factories: map[eventsourcing.Kind]Factory[K]{},
		upcasters: map[eventsourcing.Kind]Upcaster{},
	}
}

type Codec[K eventsourcing.ID] struct {
	factories map[eventsourcing.Kind]Factory[K]
	upcasters map[eventsourcing.Kind]Upcaster
}

func (j *Codec[K]) RegisterFactory(kind eventsourcing.Kind, factory Factory[K]) {
	j.factories[kind] = factory
}

func (j *Codec[K]) RegisterUpcaster(kind eventsourcing.Kind, upcaster Upcaster) {
	j.upcasters[kind] = upcaster
}

func (Codec[K]) Encode(v eventsourcing.Kinder) ([]byte, error) {
	b, err := api.Marshal(v)
	return b, faults.Wrap(err)
}

func (j Codec[K]) Decode(data []byte, meta eventsourcing.DecoderMeta[K]) (eventsourcing.Kinder, error) {
	factory := j.factories[meta.Kind]
	if factory == nil {
		return nil, faults.Errorf("no factory registered for kind '%s'", meta.Kind)
	}

	target := factory(meta.AggregateID)

	if len(data) == 0 {
		return target, nil
	}

	err := api.Unmarshal(data, target)
	if err != nil {
		return nil, faults.Wrap(err)
	}

	k := meta.Kind
	upcaster := j.upcasters[k]
	for upcaster != nil {
		target, err = upcaster(target)
		if err != nil {
			return nil, faults.Errorf("failed to apply '%s' upcast: %w", k, err)
		}
		k = target.GetKind()
		upcaster = j.upcasters[k]
	}

	return target, nil
}
