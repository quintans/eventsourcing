package eventsourcing

import (
	"errors"
	"reflect"
	"slices"

	"github.com/quintans/faults"
)

type Kind string

func (a Kind) String() string {
	return string(a)
}

type Kinder interface {
	GetKind() Kind
}

type Eventer interface {
	Kinder
}

type Handler[E any] func(E)

type RootAggregate[K ID] struct {
	_id       K
	_registry *Registry
}

// NewRootAggregate creates an aggregate root that uses registry for event handling.
func NewRootAggregate[K ID](registry *Registry, id K) RootAggregate[K] {
	return registry.NewRootAggregate(id)
}

// NewRootAggregate creates an aggregate root that uses r for event handling.
func (r *Registry) NewRootAggregate[K ID](id K) RootAggregate[K] {
	return RootAggregate[K]{
		_id:       id,
		_registry: r,
	}
}

func (a *RootAggregate[K]) GetID() K {
	if a == nil {
		var zero K
		return zero
	}
	return a._id
}

// PendingEvents returns the events that were applied but not saved yet, without clearing them.
func (a *RootAggregate[K]) PendingEvents() []Eventer {
	return a._registry.PendingEvents()
}

func (a *RootAggregate[K]) PopEvents() []Eventer {
	return a._registry.PopEvents()
}

func (a *RootAggregate[K]) HandleEvent(event Eventer) error {
	return a._registry.handlerCall(event)
}

// EventHandler registers a typed handler for the event kind reported by the zero value of E.
func (r *Registry) EventHandler[E Eventer](handler Handler[E]) {
	EventHandler(r, handler)
}

// EventHandler registers a typed handler with any EventRegister.
func EventHandler[E Eventer](r EventRegister, handler Handler[E]) {
	var zero E
	r.RegisterEvent(zero.GetKind(), func(e Eventer) {
		handler(e.(E))
	})
}

func (a *Registry) RegisterEvent(kind Kind, handler func(e Eventer)) {
	a.registry[kind] = handler
}

type EventRegister interface {
	RegisterEvent(kind Kind, handler func(e Eventer))
}

type Registry struct {
	events   []Eventer
	registry map[Kind]func(Eventer)
}

func NewRegistry() *Registry {
	return &Registry{
		registry: map[Kind]func(Eventer){},
	}
}

// PendingEvents returns a copy of the events that were applied but not saved yet, without clearing them.
func (a *Registry) PendingEvents() []Eventer {
	return slices.Clone(a.events)
}

// PopEvents returns the pending events and clears them.
func (a *Registry) PopEvents() []Eventer {
	evs := a.events
	a.events = nil
	return evs
}

func (a *Registry) handlerCall(event Eventer) error {
	handler := a.registry[event.GetKind()]
	if handler == nil {
		return faults.Errorf("no handler registered for %s: %w", event.GetKind(), ErrHandlerNotFound)
	}
	handler(event)

	return nil
}

func (a *Registry) ApplyChange(event Eventer) error {
	if err := a.handlerCall(event); err != nil {
		return err
	}

	a.events = append(a.events, event)
	return nil
}

var (
	ErrHandlerNotFound    = errors.New("handler not found")
	ErrWrongHandlerInput  = errors.New("handler input must be one of type eventsourcing.Eventer")
	ErrWrongHandlerOutput = errors.New("handler should not return anything")
)

var eventerInterface = reflect.TypeFor[Eventer]()

// HandlerCall calls event handlers method using reflection.
// The handler methods must have the signature Handle<Event>(Event).
//
//	type Created struct{}
//
//	type Foo struct{}
//	func (*Foo) HandleCreated(Created) {
//		...
//	}
func HandlerCall[K ID](a Aggregater[K], event Eventer) error {
	var name string
	if t := reflect.TypeOf(event); t.Kind() == reflect.Pointer {
		name = t.Elem().Name()
	} else {
		name = t.Name()
	}
	methodName := "Handle" + name
	method := reflect.ValueOf(a).MethodByName(methodName)
	if (method == reflect.Value{}) {
		return faults.Errorf("handler method %s: %w", methodName, ErrHandlerNotFound)
	}
	mt := method.Type()
	if mt.NumIn() != 1 || !mt.In(0).Implements(eventerInterface) {
		return faults.Errorf("handler method %s: %w", methodName, ErrWrongHandlerInput)
	}
	if mt.NumOut() != 0 {
		return faults.Errorf("handler method %s: %w", methodName, ErrWrongHandlerOutput)
	}
	_ = method.Call([]reflect.Value{reflect.ValueOf(event)})
	return nil
}
