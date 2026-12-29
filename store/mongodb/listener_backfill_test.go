//go:build unit

package mongodb

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"

	"github.com/quintans/eventsourcing/encoding"
	"github.com/quintans/eventsourcing/eventid"
)

// a real one, of the time 1798565782.5
const tokenHex = "826B33D59600000005" + "2B022C0100296E5A100424D5F6B1C7D74E0E9B2F3B7E1C2D3A4F463C5F6964003C303148375A5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A5A000004"

func raw(t *testing.T, doc any) bson.Raw {
	t.Helper()
	b, err := bson.Marshal(doc)
	require.NoError(t, err)
	return b
}

func TestPositionToken(t *testing.T) {
	resume := raw(t, bson.D{{Key: "_data", Value: tokenHex}})
	id := eventid.New()
	for name, p := range map[string]position{
		"interrupted while forwarding the stored events": {eventID: id},
		"start of the change stream":                     {startAt: primitive.Timestamp{T: 1798565782, I: 5}, eventID: id},
		"resume token":                                   {resumeToken: resume, eventID: id},
		"without an event":                               {resumeToken: resume},
		"lower case":                                     {resumeToken: raw(t, bson.D{{Key: "_data", Value: "82ab"}}), eventID: id},
		"not hexadecimal":                                {resumeToken: raw(t, bson.D{{Key: "_data", Value: "x"}}), eventID: id},
		"with more fields":                               {resumeToken: raw(t, bson.D{{Key: "_data", Value: tokenHex}, {Key: "_typeBits", Value: []byte{1}}}), eventID: id},
	} {
		t.Run(name, func(t *testing.T) {
			token, err := p.token()
			require.NoError(t, err)
			got, err := parsePosition(token)
			require.NoError(t, err)
			require.Equal(t, p, got)
		})
	}

	// the token of older releases
	got, err := parsePosition(resume)
	require.NoError(t, err)
	require.Equal(t, position{resumeToken: resume}, got)
	require.Equal(t, primitive.Timestamp{T: 0x6B33D596, I: 5}, got.clusterTime())

	// the key-value store of MySQL has a limit of 256 characters
	token, err := position{resumeToken: resume, eventID: id}.token()
	require.NoError(t, err)
	require.Less(t, len(encoding.Base64(token).String()), len(encoding.Base64(resume).String()))

	got, err = parsePosition(nil)
	require.NoError(t, err)
	require.Equal(t, position{}, got)
	for _, token := range []string{"nope", "\x01", "\x09aaaaaaaaaaaaaaaa", "\x02aaaaaaaaaaaaaaaa123", "\x03aaaaaaaaaaaaaaaa"} {
		_, err := parsePosition([]byte(token))
		require.Error(t, err, "%q", token)
	}
}

func TestPositionOrder(t *testing.T) {
	now := time.Now()
	older, newer := eventid.NewWithTime(now), eventid.NewWithTime(now.Add(time.Second))
	at := func(data string, id eventid.EventID) position {
		return position{resumeToken: raw(t, bson.D{{Key: "_data", Value: data}}), eventID: id}
	}
	start := func(i uint32, id eventid.EventID) position {
		return position{startAt: primitive.Timestamp{T: 1, I: i}, eventID: id}
	}

	require.True(t, at("820000000100000002", older).after(at("820000000100000001AA", older)), "whatever the length")
	require.False(t, at("820000000100000001", older).after(at("820000000100000001", older)))
	require.True(t, at("820000000100000001", newer).after(at("820000000100000009", older)), "the time can be of another server")
	require.True(t, at("820000000100000002", older).after(start(1, older)))
	require.False(t, at("820000000100000001", older).after(start(2, older)))
	require.True(t, start(1, older).after(position{eventID: older}), "all the stored events were forwarded")
	require.True(t, at("820000000100000001", older).after(at("820000000100000009", eventid.Zero)), "newer than the token of an older release")

	p := start(1, newer)
	p.advance(older)
	require.Equal(t, newer, p.eventID, "it never moves back")
}
