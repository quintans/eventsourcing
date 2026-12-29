package mysql

import (
	"context"
	"database/sql"
	"time"

	"github.com/quintans/faults"
)

// clockStep is how often the offset of a time zone can change. All the changes are at a multiple of it, in UTC.
const clockStep = 15 * time.Minute

// serverClock converts the times in the binlog to the ones that the store returns.
//
// The server converts a TIMESTAMP from the time zone of the session, when it is saved, and back to it, when it is read.
// The store saves the times in UTC without telling the server, so in another time zone the instant that the server has,
// which is the one in the binlog, is not the right one. Only the server can do the conversion for all its time zones.
type serverClock struct {
	db *sql.DB
	// the last offset, since most of the events are close to the previous one
	step   time.Time
	offset time.Duration
}

func (c *serverClock) convert(ctx context.Context, t time.Time) (time.Time, error) {
	step := t.Truncate(clockStep)
	if !step.Equal(c.step) {
		var local time.Time
		if err := c.db.QueryRowContext(ctx, "SELECT FROM_UNIXTIME(?)", step.Unix()).Scan(&local); err != nil {
			return time.Time{}, faults.Errorf("converting %s to the time zone of the server: %w", t, err)
		}
		c.step, c.offset = step, local.Sub(step)
	}
	return t.Add(c.offset), nil
}
