package sink

import (
	"context"
	"log/slog"
	"sync"

	"github.com/quintans/eventsourcing/encoding"
	"github.com/quintans/eventsourcing/log"
	"github.com/quintans/eventsourcing/store"
)

const resumeBuffer = 1_000

type resumeToken struct {
	key   string
	value encoding.Base64
}

// ResumeSaver saves the resume tokens of a sink in the background, in the order they were given.
//
// It is fine if saving sporadically fails. The feed will just pick up from an earlier position.
type ResumeSaver struct {
	logger  *slog.Logger
	kvStore store.KVWStore
	tokens  chan resumeToken
	done    chan struct{}
	stopped chan struct{}
	once    sync.Once
}

func NewResumeSaver(logger *slog.Logger, kvStore store.KVWStore) *ResumeSaver {
	s := &ResumeSaver{
		logger:  logger,
		kvStore: kvStore,
		tokens:  make(chan resumeToken, resumeBuffer),
		done:    make(chan struct{}),
		stopped: make(chan struct{}),
	}
	go s.run()

	return s
}

func (s *ResumeSaver) run() {
	defer close(s.stopped)

	for {
		select {
		case t := <-s.tokens:
			s.put(t)
		case <-s.done:
			// saves what is left
			for {
				select {
				case t := <-s.tokens:
					s.put(t)
				default:
					return
				}
			}
		}
	}
}

func (s *ResumeSaver) put(t resumeToken) {
	value := t.value.String()
	err := s.kvStore.Put(context.Background(), t.key, value)
	if err != nil {
		s.logger.Error("Failed to save sink resume key",
			"key", t.key,
			"resume", value,
			log.Err(err),
		)
	}
}

// Save queues the token to be saved under the key. It does nothing after Close.
func (s *ResumeSaver) Save(key string, token encoding.Base64) {
	select {
	case <-s.done:
		return
	default:
	}

	select {
	case s.tokens <- resumeToken{key: key, value: token}:
	case <-s.done:
	}
}

// Close saves the queued tokens and stops. It can be called more than once.
func (s *ResumeSaver) Close() {
	s.once.Do(func() { close(s.done) })
	<-s.stopped
}
