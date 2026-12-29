// Package transfer is an example of a process manager: it moves money between two accounts, which are saved in
// different transactions, and gives it back if the destination refuses it.
package transfer

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/avast/retry-go/v3"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/encoding/jsoncodec"
	"github.com/quintans/eventsourcing/eventid"
	"github.com/quintans/eventsourcing/projection"
	"github.com/quintans/eventsourcing/sink"
	"github.com/quintans/eventsourcing/util/ids"
)

type (
	Accounts  = eventsourcing.EventStore[*Account, ids.AggID, *ids.AggID]
	Transfers = eventsourcing.EventStore[*Transfer, ids.AggID, *ids.AggID]
)

// The steps of a transfer, each with a single answer.
const (
	stepDebit  = "debit"
	stepCredit = "credit"
	stepRefund = "refund"
)

var _ projection.Projection[ids.AggID] = (*Process)(nil)

// Process reacts to the events of the accounts and of the transfers.
// It is run as a projection, but instead of updating a read model it changes aggregates.
type Process struct {
	accounts  Accounts
	transfers Transfers
	codec     eventsourcing.Codec[ids.AggID]
}

func NewProcess(repo eventsourcing.EsRepository[ids.AggID]) (*Process, error) {
	codec := NewCodec()
	accounts, err := eventsourcing.NewEventStore[*Account](repo, codec)
	if err != nil {
		return nil, err
	}
	transfers, err := eventsourcing.NewEventStore[*Transfer](repo, codec)
	if err != nil {
		return nil, err
	}
	return &Process{accounts: accounts, transfers: transfers, codec: codec}, nil
}

func NewCodec() *jsoncodec.Codec[ids.AggID] {
	c := jsoncodec.New[ids.AggID]()
	c.RegisterAggregate(dehydratedAccount)
	c.RegisterEvent[*AccountOpened]()
	c.RegisterEvent[*AccountClosed]()
	c.RegisterEvent[*MoneyDebited]()
	c.RegisterEvent[*DebitRefused]()
	c.RegisterEvent[*MoneyCredited]()
	c.RegisterEvent[*CreditRefused]()
	c.RegisterEvent[*MoneyRefunded]()

	c.RegisterAggregate(dehydratedTransfer)
	c.RegisterEvent[*TransferRequested]()
	c.RegisterEvent[*CreditApproved]()
	c.RegisterEvent[*RefundApproved]()
	c.RegisterEvent[*TransferCompleted]()
	c.RegisterEvent[*TransferFailed]()
	return c
}

// Request saves a new transfer and returns its ID. The money is moved later, when the process receives the event.
//
// It checks that the accounts exist, so that the process does not have to deal with a transfer that nobody can answer.
func (p *Process) Request(ctx context.Context, from, to ids.AggID, money int64) (ids.AggID, error) {
	for _, id := range []ids.AggID{from, to} {
		if _, err := p.accounts.Retrieve(ctx, id); err != nil {
			return ids.Zero, fmt.Errorf("account %s: %w", id, err)
		}
	}
	t, err := newTransfer(from, to, money)
	if err != nil {
		return ids.Zero, err
	}
	return t.GetID(), p.transfers.Create(ctx, t)
}

func (*Process) Name() string { return "transfer-process" }

func (*Process) CatchUpOptions() projection.CatchUpOptions {
	return projection.CatchUpOptions{
		AggregateKinds: []eventsourcing.Kind{KindAccount, KindTransfer},
	}
}

// Handle changes a single aggregate for each event, and can be repeated.
// If it fails, nothing was saved, or it was and the repetition does nothing.
func (p *Process) Handle(ctx context.Context, msg projection.Message[ids.AggID]) error {
	m := msg.Message
	if !concerns(m) {
		return nil
	}
	event, err := p.codec.Decode(m.Body, eventsourcing.DecoderMeta[ids.AggID]{Kind: m.Kind})
	if err != nil {
		return err
	}

	// what is saved belongs to the same tenant and request, and points to the event that caused it
	ctx = eventsourcing.SetCtxDiscriminator(ctx, m.Discriminator)
	ctx = eventsourcing.SetCtxMetadata(ctx, causedBy(m.Metadata, m.ID))

	switch e := event.(type) {
	// the transfer decided what to do next: ask an account to do it
	case *TransferRequested:
		return p.askAccount(ctx, e.From, m.AggregateID, stepDebit, func(a *Account) error { return a.Debit(m.AggregateID, e.Money) })
	case *CreditApproved:
		return p.askAccount(ctx, e.To, m.AggregateID, stepCredit, func(a *Account) error { return a.Credit(m.AggregateID, e.Money) })
	case *RefundApproved:
		return p.askAccount(ctx, e.From, m.AggregateID, stepRefund, func(a *Account) error { return a.Refund(m.AggregateID, e.Money) })

	// an account answered: the transfer decides what to do next
	case *MoneyDebited:
		return p.answer(ctx, e.TransferID, stepDebit, (*Transfer).debited)
	case *DebitRefused:
		return p.answer(ctx, e.TransferID, stepDebit, func(t *Transfer) error { return t.debitRefused(e.Reason) })
	case *MoneyCredited:
		return p.answer(ctx, e.TransferID, stepCredit, (*Transfer).credited)
	case *CreditRefused:
		return p.answer(ctx, e.TransferID, stepCredit, func(t *Transfer) error { return t.creditRefused(e.Reason) })
	case *MoneyRefunded:
		return p.answer(ctx, e.TransferID, stepRefund, (*Transfer).refunded)
	}
	return nil
}

// causedBy returns the metadata for what is saved because of an event.
func causedBy(metadata eventsourcing.Metadata, eventID eventid.EventID) eventsourcing.Metadata {
	m := eventsourcing.Metadata{}
	maps.Copy(m, metadata)
	m["causation_id"] = eventID.String()
	return m
}

// concerns reports whether the message has an event of an account or of a transfer. The message bus can have the events
// of other aggregates, and the markers added by a migration, which the codec does not know.
func concerns(m *sink.Message[ids.AggID]) bool {
	return (m.AggregateKind == KindAccount || m.AggregateKind == KindTransfer) &&
		m.Kind != eventsourcing.KindNoOpEvent && m.Kind != eventsourcing.InvalidatedKind
}

func (p *Process) askAccount(ctx context.Context, id, transferID ids.AggID, step string, do func(*Account) error) error {
	return once(ctx, p.accounts, id, transferID, step, do)
}

func (p *Process) answer(ctx context.Context, transferID ids.AggID, step string, do func(*Transfer) error) error {
	return once(ctx, p.transfers, transferID, transferID, step, do)
}

// once changes an aggregate only the first time that it is called for a step of a transfer.
//
// The key has the step and not the ID of the event, because an event that is replaced by a migration is delivered again
// with another ID.
func once[T eventsourcing.Aggregater[ids.AggID]](
	ctx context.Context,
	es eventsourcing.EventStore[T, ids.AggID, *ids.AggID],
	id, transferID ids.AggID,
	step string,
	do func(T) error,
) error {
	key := fmt.Sprintf("transfer/%s/%s", transferID, step)
	// Someone else can change the aggregate at the same time. It is retried here because it succeeds right away,
	// while an error makes the events that follow wait longer.
	return retry.Do(
		func() error {
			return es.Update(ctx, id, func(a T) (T, error) { return a, do(a) }, eventsourcing.WithIdempotencyKey(key))
		},
		retry.Context(ctx),
		retry.Attempts(10),
		retry.Delay(5*time.Millisecond),
		retry.LastErrorOnly(true),
		retry.RetryIf(func(err error) bool { return errors.Is(err, eventsourcing.ErrConcurrentModification) }),
	)
}
