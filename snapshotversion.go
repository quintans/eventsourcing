package eventsourcing

import "errors"

// SnapshotVersioner is implemented by the aggregates that version the state saved in their snapshots.
//
// Raise the version whenever the fields of the aggregate, or what its event handlers do to them, change.
// The snapshots saved with another version are ignored, and the aggregate is loaded from its events.
// Otherwise it would be loaded with an outdated state, without an error.
type SnapshotVersioner interface {
	// SnapshotVersion must return a constant. Without this method, the version is 0.
	SnapshotVersion() uint32
}

// SnapshotVersionOf returns the version of the snapshots of an aggregate, or 0 if it does not have one.
func SnapshotVersionOf(aggregate Kinder) uint32 {
	if v, ok := aggregate.(SnapshotVersioner); ok {
		return v.SnapshotVersion()
	}
	return 0
}

// ErrDiscardSnapshot is returned by the function given to [EsRepository.Forget] for a snapshot that cannot be decoded.
// The repository must delete it, because it can have the data to be forgotten.
var ErrDiscardSnapshot = errors.New("discard snapshot")
