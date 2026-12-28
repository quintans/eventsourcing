package eventsourcing

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCtxMetadata(t *testing.T) {
	require.Nil(t, MetadataFromCtx(t.Context()))
	require.Nil(t, MetadataFromCtx(SetCtxMetadata(t.Context(), Metadata{})))

	meta := Metadata{"actor": "u-1"}
	parent := SetCtxMetadata(t.Context(), meta)
	child := MergeCtxMetadata(parent, Metadata{"actor": "u-2", "correlation_id": "c-1"})

	// nobody can change what is in the context
	meta["actor"] = "changed"
	MetadataFromCtx(parent)["actor"] = "changed"

	require.Equal(t, Metadata{"actor": "u-1"}, MetadataFromCtx(parent))
	require.Equal(t, Metadata{"actor": "u-2", "correlation_id": "c-1"}, MetadataFromCtx(child))
	require.Equal(t, Metadata{"b": "2"}, MetadataFromCtx(SetCtxMetadata(child, Metadata{"b": "2"})))
	require.Equal(t, Metadata{"b": "2"}, MetadataFromCtx(MergeCtxMetadata(t.Context(), Metadata{"b": "2"})))
}
