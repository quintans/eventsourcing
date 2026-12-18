package store

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDiscriminatorSQLKeys(t *testing.T) {
	require.NoError(t, DiscriminatorFilter{{Key: "tenant_id2", Values: []string{"a b"}}}.ValidateSQL())
	for _, key := range []string{"", "tenant id", "tenant.id", "tenant,region", "tenant)"} {
		require.Error(t, DiscriminatorFilter{{Key: key}}.ValidateSQL())
	}
	require.Error(t, DiscriminatorFilter{nil}.ValidateSQL())
}
