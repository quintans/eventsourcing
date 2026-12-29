//go:build unit

package mysql

import (
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing/eventid"
)

func TestPositionToken(t *testing.T) {
	binlog := mysql.Position{Name: "mysql-bin.000003", Pos: 1234}
	id := eventid.New()
	for token, p := range map[string]position{
		"":                                     {},
		"mysql-bin.000003:1234":                {binlog: binlog}, // the token of older releases
		"mysql-bin.000003:1234;" + id.String(): {binlog: binlog, eventID: id},
		";" + id.String():                      {eventID: id}, // interrupted while forwarding the stored events
	} {
		require.Equal(t, token, string(p.token()))
		got, err := parsePosition(token)
		require.NoError(t, err)
		require.Equal(t, p, got)
	}

	for _, token := range []string{"nope", "mysql-bin.000003:nope", "mysql-bin.000003:1:2", "mysql-bin.000003:1234;nope"} {
		_, err := parsePosition(token)
		require.Error(t, err, token)
	}
}

func TestPositionOrder(t *testing.T) {
	now := time.Now()
	older, newer := eventid.NewWithTime(now), eventid.NewWithTime(now.Add(time.Second))
	at := func(file string, pos uint32, id eventid.EventID) position {
		return position{binlog: mysql.Position{Name: file, Pos: pos}, eventID: id}
	}

	require.True(t, at("bin.000001", 2, older).after(at("bin.000001", 1, older)))
	require.True(t, at("bin.000010", 1, older).after(at("bin.000009", 2, older)))
	require.False(t, at("bin.000001", 1, older).after(at("bin.000001", 1, older)))
	require.True(t, at("bin.000001", 1, newer).after(at("bin.000009", 1, older)), "the binlog can be reset")
	require.True(t, at("bin.000001", 1, older).after(position{eventID: older}), "all the stored events were forwarded")
	require.True(t, at("bin.000002", 1, older).after(at("bin.000001", 1, eventid.Zero)), "newer than the token of an older release")

	p := at("bin.000001", 1, newer)
	p.advance(older)
	require.Equal(t, newer, p.eventID, "it never moves back")
}
