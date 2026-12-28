package store

import (
	"encoding/json/v2"

	"github.com/quintans/faults"

	"github.com/quintans/eventsourcing"
)

// MetadataColumn is the column of the events table with the metadata, as JSON.
const MetadataColumn = "metadata"

// EncodeMetadata returns the metadata as JSON.
func EncodeMetadata(meta eventsourcing.Metadata) (string, error) {
	b, err := json.Marshal(meta)
	if err != nil {
		return "", faults.Errorf("encoding metadata: %w", err)
	}
	return string(b), nil
}

// DecodeMetadata is the inverse of [EncodeMetadata]. Without data there is no metadata.
func DecodeMetadata(data []byte) (eventsourcing.Metadata, error) {
	if len(data) == 0 {
		return nil, nil
	}
	var meta eventsourcing.Metadata
	if err := json.Unmarshal(data, &meta); err != nil {
		return nil, faults.Errorf("decoding metadata: %w", err)
	}
	if len(meta) == 0 {
		return nil, nil
	}
	return meta, nil
}
