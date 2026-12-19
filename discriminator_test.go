package eventsourcing

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMergeCtxDiscriminatorDoesNotChangeTheParent(t *testing.T) {
	parent := SetCtxDiscriminator(context.Background(), Discriminator{"tenant": "a"})
	child := MergeCtxDiscriminator(parent, Discriminator{"region": "eu"})

	require.Equal(t, Discriminator{"tenant": "a"}, DiscriminatorFromCtx(parent))
	require.Equal(t, Discriminator{"tenant": "a", "region": "eu"}, DiscriminatorFromCtx(child))
}

func TestNoOpEventIsAKinder(t *testing.T) {
	var k Kinder = NoOpEvent{}
	require.Equal(t, KindNoOpEvent, k.GetKind())
}
