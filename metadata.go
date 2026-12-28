package eventsourcing

import (
	"context"
	"maps"
)

// Metadata has the circumstances in which an event was created, like who made the change or the ID of the request.
// The application chooses the keys. It is nil for an event without metadata.
//
// It is saved with the event and delivered to the projections, but it is not used to select events.
// For that, use a [Discriminator].
type Metadata map[string]string

type metadataKey struct{}

// MetadataFromCtx returns a copy of the metadata in the context, or nil if there is none.
func MetadataFromCtx(ctx context.Context) Metadata {
	meta, _ := ctx.Value(metadataKey{}).(Metadata)
	if len(meta) == 0 {
		return nil
	}
	return maps.Clone(meta)
}

// SetCtxMetadata returns a context with the metadata to be saved in all the events created with it,
// replacing the one that is already in the context.
//
// Forget does not change the metadata, so it must not have personal data.
func SetCtxMetadata(ctx context.Context, meta Metadata) context.Context {
	return context.WithValue(ctx, metadataKey{}, maps.Clone(meta))
}

// MergeCtxMetadata is like [SetCtxMetadata] but keeps the other keys that are already in the context.
func MergeCtxMetadata(ctx context.Context, meta Metadata) context.Context {
	m := MetadataFromCtx(ctx)
	if m == nil {
		m = Metadata{}
	}
	maps.Copy(m, meta)

	return context.WithValue(ctx, metadataKey{}, m)
}
