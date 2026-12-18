package projection

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/store"
	"github.com/stretchr/testify/require"
)

type resumeTokens map[string]Token

func (tokens resumeTokens) Get(_ context.Context, key string) (string, error) {
	token, ok := tokens[key]
	if !ok {
		return "", store.ErrResumeTokenNotFound
	}
	return token.String(), nil
}

func TestCatchupAfter(t *testing.T) {
	early := eventid.TimeOnly(time.Unix(100, 0))
	late := early.OffsetTime(time.Second)
	for _, tc := range []struct {
		name    string
		tokens  resumeTokens
		after   eventid.EventID
		catchup bool
	}{
		{"first split behind", resumeTokens{"p:t#1": {EventID: early}, "p:t#2": {EventID: late}}, early, true},
		{"second split behind", resumeTokens{"p:t#1": {EventID: late, Done: true}, "p:t#2": {EventID: early}}, early, true},
		{"missing split", resumeTokens{"p:t#2": {EventID: late, Done: true}}, eventid.Zero, true},
		{"completed", resumeTokens{"p:t#1": {EventID: late, Done: true}, "p:t#2": {EventID: late, Done: true}}, late, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			after, catchup, err := catchupAfter(t.Context(), "t", "p", tc.tokens, 2)
			require.NoError(t, err)
			require.Equal(t, tc.after, after)
			require.Equal(t, tc.catchup, catchup)
		})
	}
}

type failingResumeStore struct{ err error }

func (s failingResumeStore) Get(context.Context, string) (string, error) {
	return "", s.err
}

func TestCatchupAfterReadFailure(t *testing.T) {
	failure := errors.New("resume store unavailable")
	_, _, err := catchupAfter(t.Context(), "t", "p", failingResumeStore{failure}, 1)
	require.ErrorIs(t, err, failure)
}
