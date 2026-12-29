//go:build unit

package mysql

import (
	"log/slog"
	"regexp"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing/util/ids"
)

func TestTableFilter(t *testing.T) {
	exact := regexp.MustCompile(tableFilter("my.db", "events", false))
	require.True(t, exact.MatchString("my.db.events"))
	for _, name := range []string{"my.db.events_old", "my.db.old_events", "other.events", "my.db.Events", "my_db.events", "x.my.db.events"} {
		require.False(t, exact.MatchString(name), name)
	}

	ignoreCase := regexp.MustCompile(tableFilter("Accounts", "Events", true))
	require.True(t, ignoreCase.MatchString("accounts.events"))
	require.False(t, ignoreCase.MatchString("accounts.events_old"))
}

func TestFeedNeedsTheDatabase(t *testing.T) {
	_, err := NewFeed[ids.AggID](slog.Default(), DBConfig{Host: "localhost", Port: 3306}, nil)
	require.Error(t, err)
}
