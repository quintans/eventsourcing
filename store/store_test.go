package store

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing"
)

func TestNilString(t *testing.T) {
	var ns NilString
	require.NoError(t, ns.Scan("a"))
	require.Equal(t, NilString("a"), ns)
	require.NoError(t, ns.Scan([]byte("b")))
	require.Equal(t, NilString("b"), ns)
	require.NoError(t, ns.Scan(nil))
	require.Empty(t, ns)
	require.Error(t, ns.Scan(42))

	// an empty string is saved as NULL
	v, err := NilString("").Value()
	require.NoError(t, err)
	require.Nil(t, v)
	v, err = NilString("x").Value()
	require.NoError(t, err)
	require.Equal(t, "x", v)
}

func TestFilterOptions(t *testing.T) {
	var f Filter
	for _, option := range []FilterOption{
		WithAggregateKinds("account", "user"),
		WithDiscriminatorFilter("tenant", "a"),
		WithDiscriminatorFilter("tenant", "b"),
		WithDiscriminatorFilter("region", "eu"),
		WithSplits(4, []uint32{1, 3}),
	} {
		option(&f)
	}

	require.Equal(t, Filter{
		AggregateKinds: []eventsourcing.Kind{"account", "user"},
		// the values of a key are grouped
		Discriminator: DiscriminatorFilter{
			{Key: "tenant", Values: []string{"a", "b"}},
			{Key: "region", Values: []string{"eu"}},
		},
		Splits:   4,
		SplitIDs: []uint32{1, 3},
	}, f)

	var replaced Filter
	WithDiscriminator(DiscriminatorFilter{{Key: "x", Values: []string{"y"}}})(&replaced)
	require.Equal(t, DiscriminatorFilter{{Key: "x", Values: []string{"y"}}}, replaced.Discriminator)

	var copied Filter
	WithFilter(f)(&copied)
	require.Equal(t, f, copied)
}

func TestDiscriminatorMerge(t *testing.T) {
	allowed := map[string]struct{}{"tenant": {}, "region": {}}
	root := eventsourcing.Discriminator{"tenant": "root", "region": "eu"}
	ctx := eventsourcing.SetCtxDiscriminator(context.Background(), eventsourcing.Discriminator{"tenant": "ctx", "ignored": "x"})

	// the context wins over the repository, and keys that are not allowed are dropped
	got := DiscriminatorMerge(ctx, allowed, root, nil, OnPersist)
	require.Equal(t, eventsourcing.Discriminator{"tenant": "ctx", "region": "eu"}, got)

	// the hook receives the discriminator of the context and what it returns replaces it
	var hookCtx *DiscriminatorHookContext
	hook := func(c *DiscriminatorHookContext) eventsourcing.Discriminator {
		hookCtx = c
		return eventsourcing.Discriminator{"tenant": "hook"}
	}
	got = DiscriminatorMerge(ctx, allowed, root, hook, OnRetrieve)
	require.Equal(t, eventsourcing.Discriminator{"tenant": "hook", "region": "eu"}, got)
	require.Equal(t, OnRetrieve, hookCtx.Kind())
	require.Equal(t, "ctx", hookCtx.Discriminator()["tenant"])
	require.Equal(t, ctx, hookCtx.Context())

	// without allowed keys there is no discriminator
	require.Empty(t, DiscriminatorMerge(ctx, nil, root, nil, OnPersist))
}

func TestEventBus(t *testing.T) {
	var calls []string
	mw := func(name string) EventBusMW[eventsourcing.Kind] {
		return func(next Subscription[eventsourcing.Kind]) Subscription[eventsourcing.Kind] {
			return func(ctx context.Context, e *eventsourcing.Event[eventsourcing.Kind]) error {
				calls = append(calls, name)
				return next(ctx, e)
			}
		}
	}
	handler := func(name string) Subscription[eventsourcing.Kind] {
		return func(_ context.Context, e *eventsourcing.Event[eventsourcing.Kind]) error {
			calls = append(calls, name+":"+e.Kind.String())
			return nil
		}
	}

	bus := New(mw("core"))
	bus.Subscribe("Created", handler("exact"), mw("first"), mw("second"))
	bus.Subscribe("*", handler("all"))

	err := bus.Publish(t.Context(),
		&eventsourcing.Event[eventsourcing.Kind]{Kind: "Created"},
		&eventsourcing.Event[eventsourcing.Kind]{Kind: "CreatedAgain"},
	)
	require.NoError(t, err)
	require.Equal(t, []string{
		// the core middlewares run first, then the ones of the subscription, last to first
		"core", "second", "first", "exact:Created",
		"core", "all:Created",
		// an exact filter does not match a longer kind
		"core", "all:CreatedAgain",
	}, calls)
}

func TestEventBusStopsOnTheFirstFailure(t *testing.T) {
	failure := errors.New("boom")
	var delivered int

	bus := New[eventsourcing.Kind]()
	bus.Subscribe("*", func(context.Context, *eventsourcing.Event[eventsourcing.Kind]) error { return failure })
	bus.Subscribe("*", func(context.Context, *eventsourcing.Event[eventsourcing.Kind]) error {
		delivered++
		return nil
	})

	err := bus.Publish(t.Context(), &eventsourcing.Event[eventsourcing.Kind]{Kind: "a"}, &eventsourcing.Event[eventsourcing.Kind]{Kind: "b"})
	require.ErrorIs(t, err, failure)
	require.Zero(t, delivered)
}
