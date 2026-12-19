package worker

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/avast/retry-go/v3"
	"github.com/hashicorp/consul/api"
	"github.com/hashicorp/go-multierror"
	"github.com/quintans/faults"
	"github.com/teris-io/shortid"
)

var _ Ledger = (*ConsulLedger)(nil)

// ConsulLedger is a member of a list of servers/ledgers managing distributed workers backed by consul.
type ConsulLedger struct {
	client     *api.Client
	prefix     string
	name       string
	expiration time.Duration

	mu  sync.Mutex
	sID string
}

func NewConsulLedger(address, family string, expiration time.Duration) (*ConsulLedger, error) {
	client, err := api.NewClient(&api.Config{Address: address})
	if err != nil {
		return nil, faults.Wrap(err)
	}

	c := &ConsulLedger{
		client:     client,
		prefix:     family,
		name:       family + "-" + shortid.MustGenerate(),
		expiration: expiration,
	}
	if _, err := c.newSession(context.Background()); err != nil {
		return nil, err
	}

	return c, nil
}

// newSession replaces the session of this ledger. The entry of the ledger is deleted when its session expires.
func (c *ConsulLedger) newSession(ctx context.Context) (string, error) {
	sEntry := &api.SessionEntry{
		TTL:      c.expiration.String(),
		Behavior: api.SessionBehaviorDelete,
		// The entry is only ever taken by this ledger, so there is no one to protect with a lock delay.
		// The default of 15s would prevent the ledger from registering again after losing its session.
		LockDelay: time.Millisecond,
	}
	sID, _, err := c.client.Session().Create(sEntry, (&api.WriteOptions{}).WithContext(ctx))
	if err != nil {
		return "", faults.Errorf("creating consul session: %w", err)
	}

	c.mu.Lock()
	c.sID = sID
	c.mu.Unlock()

	return sID, nil
}

// session returns a live session, renewing the current one or creating another if it expired.
func (c *ConsulLedger) session(ctx context.Context) (string, error) {
	c.mu.Lock()
	sID := c.sID
	c.mu.Unlock()

	entry, _, err := c.client.Session().Renew(sID, (&api.WriteOptions{}).WithContext(ctx))
	if err != nil {
		return "", faults.Errorf("renewing consul session: %w", err)
	}
	if entry != nil {
		return sID, nil
	}

	// the session expired, taking the entry of this ledger with it
	return c.newSession(ctx)
}

func (c *ConsulLedger) Name() string {
	return c.name
}

// Peers lists all servers and the workers under each of them
func (c *ConsulLedger) Peers(ctx context.Context) ([]Peer, error) {
	peersWorkers := []Peer{}
	options := &api.QueryOptions{}
	options = options.WithContext(ctx)
	peers, _, err := c.client.KV().Keys(c.prefix+"-", "", options)
	if err != nil {
		return nil, faults.Wrap(err)
	}
	type result struct {
		MemberID string
		KVPair   *api.KVPair
		Err      error
	}
	var allErr error
	ch := make(chan result, len(peers))
	for _, peerID := range peers {
		go func(m string) {
			r := result{
				MemberID: m,
			}
			_ = retry.Do(
				func() error {
					r.KVPair, _, r.Err = c.client.KV().Get(m, options)
					return r.Err
				},
				retry.Attempts(retries),
			)
			r.Err = faults.Wrap(r.Err)
			ch <- r
		}(peerID)
	}
	// collect only after all the lookups were launched
	for range peers {
		r := <-ch
		if r.Err != nil {
			allErr = multierror.Append(allErr, r.Err)
		} else if r.KVPair != nil {
			peersWorkers = append(peersWorkers, Peer{
				Name:    r.MemberID,
				Workers: splitWorkers(string(r.KVPair.Value)),
			})
		}
	}
	if allErr != nil {
		return nil, allErr
	}

	return peersWorkers, nil
}

// Register registers the workers under this ledger
func (c *ConsulLedger) Register(ctx context.Context, workers []string) error {
	options := (&api.WriteOptions{}).WithContext(ctx)

	sID, err := c.session(ctx)
	if err != nil {
		return err
	}

	kv := &api.KVPair{
		Session: sID,
		Key:     c.name,
		Value:   []byte(strings.Join(workers, separator)),
	}

	acquired, _, err := c.client.KV().Acquire(kv, options)
	if err != nil {
		return faults.Wrap(err)
	}
	if acquired {
		return nil
	}

	// The entry is held by a session that is no longer ours. We start over with a new one.
	_, _ = c.client.Session().Destroy(sID, options)
	sID, err = c.newSession(ctx)
	if err != nil {
		return err
	}
	kv.Session = sID
	acquired, _, err = c.client.KV().Acquire(kv, options)
	if err != nil {
		return faults.Wrap(err)
	}
	if !acquired {
		return faults.Errorf("unable to register workers under '%s'", c.name)
	}

	return nil
}

// Close removes this ledger from the list
func (c *ConsulLedger) Close(ctx context.Context) error {
	options := (&api.WriteOptions{}).WithContext(ctx)

	c.mu.Lock()
	sID := c.sID
	c.mu.Unlock()

	// destroying the session deletes the entry, since the session has the delete behaviour
	_, err := c.client.Session().Destroy(sID, options)
	if err != nil {
		return faults.Errorf("destroying consul session: %w", err)
	}
	_, err = c.client.KV().Delete(c.name, options)

	return faults.Wrap(err)
}
