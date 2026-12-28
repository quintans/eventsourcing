//go:build unit

package postgresql

import (
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/stretchr/testify/require"

	"github.com/quintans/eventsourcing/eventid"
)

func TestPositionToken(t *testing.T) {
	for _, p := range []position{
		{},
		{lsn: 0x16B3748}, // the token of older releases
		{lsn: 0x16B3748, eventID: eventid.New()},
		{eventID: eventid.New()}, // interrupted before there was a slot
	} {
		got, err := parsePosition(string(p.token()))
		require.NoError(t, err)
		require.Equal(t, p, got)
	}
	require.Equal(t, "0/16B3748", string(position{lsn: 0x16B3748}.token()))

	for _, token := range []string{"", "nope", "0/16B3748;nope"} {
		_, err := parsePosition(token)
		require.Error(t, err, token)
	}
}

func TestPositionOrder(t *testing.T) {
	now := time.Now()
	older, newer := eventid.NewWithTime(now), eventid.NewWithTime(now.Add(time.Second))
	at := func(lsn pglogrepl.LSN, id eventid.EventID) position { return position{lsn: lsn, eventID: id} }

	require.True(t, at(2, older).after(at(1, older)))
	require.False(t, at(1, older).after(at(1, older)))
	require.True(t, at(1, newer).after(at(2, older)), "the LSN restarts in another server")
	require.True(t, at(2, older).after(at(1, eventid.Zero)), "newer than the token of an older release")

	p := at(1, newer)
	p.advance(older)
	require.Equal(t, newer, p.eventID, "it never moves back")
}
