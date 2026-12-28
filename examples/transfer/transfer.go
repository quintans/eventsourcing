package transfer

import (
	"errors"
	"fmt"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/util/ids"
)

const KindTransfer = eventsourcing.Kind("Transfer")

type Status string

const (
	Requested Status = "REQUESTED"
	Crediting Status = "CREDITING"
	Refunding Status = "REFUNDING"
	Completed Status = "COMPLETED"
	Failed    Status = "FAILED"
)

// CreditApproved and RefundApproved are decisions. They have what is needed to carry them out.
type (
	TransferRequested struct {
		From, To ids.AggID
		Money    int64
	}
	CreditApproved struct {
		To    ids.AggID
		Money int64
	}
	RefundApproved struct {
		From   ids.AggID
		Money  int64
		Reason string
	}
	TransferCompleted struct{}
	TransferFailed    struct{ Reason string }
)

func (*TransferRequested) GetKind() eventsourcing.Kind { return "TransferRequested" }
func (*CreditApproved) GetKind() eventsourcing.Kind    { return "CreditApproved" }
func (*RefundApproved) GetKind() eventsourcing.Kind    { return "RefundApproved" }
func (*TransferCompleted) GetKind() eventsourcing.Kind { return "TransferCompleted" }
func (*TransferFailed) GetKind() eventsourcing.Kind    { return "TransferFailed" }

// Transfer is the memory of the process: what was requested, how far it went and what to do next.
type Transfer struct {
	eventsourcing.RootAggregate[ids.AggID]
	_reg *eventsourcing.Registry

	from, to ids.AggID
	money    int64
	status   Status
	reason   string
}

func newTransfer(from, to ids.AggID, money int64) (*Transfer, error) {
	if money <= 0 {
		return nil, errors.New("the money of a transfer must be positive")
	}
	if from == to {
		return nil, errors.New("a transfer needs two different accounts")
	}
	t := dehydratedTransfer(ids.New())
	return t, t._reg.ApplyChange(&TransferRequested{From: from, To: to, Money: money})
}

func dehydratedTransfer(id ids.AggID) *Transfer {
	reg := eventsourcing.NewRegistry()
	t := &Transfer{RootAggregate: reg.NewRootAggregate(id), _reg: reg}
	reg.EventHandler(func(e *TransferRequested) {
		t.from, t.to, t.money, t.status = e.From, e.To, e.Money, Requested
	})
	reg.EventHandler(func(*CreditApproved) { t.status = Crediting })
	reg.EventHandler(func(e *RefundApproved) { t.status, t.reason = Refunding, e.Reason })
	reg.EventHandler(func(*TransferCompleted) { t.status = Completed })
	reg.EventHandler(func(e *TransferFailed) { t.status, t.reason = Failed, e.Reason })
	return t
}

func (*Transfer) GetKind() eventsourcing.Kind { return KindTransfer }

func (t *Transfer) Status() Status { return t.status }

// Reason tells why the transfer failed.
func (t *Transfer) Reason() string { return t.reason }

func (t *Transfer) debited() error {
	return t.next(Requested, &CreditApproved{To: t.to, Money: t.money})
}

func (t *Transfer) debitRefused(reason string) error {
	return t.next(Requested, &TransferFailed{Reason: reason})
}

func (t *Transfer) credited() error {
	return t.next(Crediting, &TransferCompleted{})
}

func (t *Transfer) creditRefused(reason string) error {
	return t.next(Crediting, &RefundApproved{From: t.from, Money: t.money, Reason: reason})
}

func (t *Transfer) refunded() error {
	return t.next(Refunding, &TransferFailed{Reason: t.reason})
}

func (t *Transfer) next(from Status, event eventsourcing.Eventer) error {
	if t.status != from {
		return fmt.Errorf("transfer %s is %s: unexpected %s", t.GetID(), t.status, event.GetKind())
	}
	return t._reg.ApplyChange(event)
}
