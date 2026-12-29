package transfer

import (
	"errors"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/util/ids"
)

const KindAccount = eventsourcing.Kind("Account")

// The answers of an account to a transfer have its ID, so that the process knows what they are about.
type (
	AccountOpened struct{ Money int64 }
	AccountClosed struct{}

	MoneyDebited struct {
		TransferID ids.AggID
		Money      int64
	}
	DebitRefused struct {
		TransferID ids.AggID
		Reason     string
	}
	MoneyCredited struct {
		TransferID ids.AggID
		Money      int64
	}
	CreditRefused struct {
		TransferID ids.AggID
		Reason     string
	}
	MoneyRefunded struct {
		TransferID ids.AggID
		Money      int64
	}
)

func (*AccountOpened) GetKind() eventsourcing.Kind { return "AccountOpened" }
func (*AccountClosed) GetKind() eventsourcing.Kind { return "AccountClosed" }
func (*MoneyDebited) GetKind() eventsourcing.Kind  { return "MoneyDebited" }
func (*DebitRefused) GetKind() eventsourcing.Kind  { return "DebitRefused" }
func (*MoneyCredited) GetKind() eventsourcing.Kind { return "MoneyCredited" }
func (*CreditRefused) GetKind() eventsourcing.Kind { return "CreditRefused" }
func (*MoneyRefunded) GetKind() eventsourcing.Kind { return "MoneyRefunded" }

type Account struct {
	eventsourcing.RootAggregate[ids.AggID]
	_reg *eventsourcing.Registry

	balance int64
	closed  bool
}

func OpenAccount(money int64) (*Account, error) {
	if money < 0 {
		return nil, errors.New("an account cannot be opened with a negative balance")
	}
	a := dehydratedAccount(ids.New())
	return a, a._reg.ApplyChange(&AccountOpened{Money: money})
}

func dehydratedAccount(id ids.AggID) *Account {
	reg := eventsourcing.NewRegistry()
	a := &Account{RootAggregate: reg.NewRootAggregate(id), _reg: reg}
	reg.EventHandler(func(e *AccountOpened) { a.balance = e.Money })
	reg.EventHandler(func(*AccountClosed) { a.closed = true })
	reg.EventHandler(func(e *MoneyDebited) { a.balance -= e.Money })
	reg.EventHandler(func(*DebitRefused) {})
	reg.EventHandler(func(e *MoneyCredited) { a.balance += e.Money })
	reg.EventHandler(func(*CreditRefused) {})
	reg.EventHandler(func(e *MoneyRefunded) { a.balance += e.Money })
	return a
}

func (*Account) GetKind() eventsourcing.Kind { return KindAccount }

func (a *Account) Balance() int64 { return a.balance }

func (a *Account) Close() error {
	if a.balance != 0 {
		return errors.New("the account still has money")
	}
	return a._reg.ApplyChange(&AccountClosed{})
}

// Debit takes the money of a transfer. A refusal is an event and not an error, because the process has to know about it
// and because it must be the answer to every repetition, even if the account has enough money by then.
func (a *Account) Debit(transferID ids.AggID, money int64) error {
	switch {
	case a.closed:
		return a.refuseDebit(transferID, "the account is closed")
	case a.balance < money:
		return a.refuseDebit(transferID, "insufficient balance")
	}
	return a._reg.ApplyChange(&MoneyDebited{TransferID: transferID, Money: money})
}

func (a *Account) refuseDebit(transferID ids.AggID, reason string) error {
	return a._reg.ApplyChange(&DebitRefused{TransferID: transferID, Reason: reason})
}

// Credit receives the money of a transfer.
func (a *Account) Credit(transferID ids.AggID, money int64) error {
	if a.closed {
		return a.refuseCredit(transferID, "the destination is closed")
	}
	return a._reg.ApplyChange(&MoneyCredited{TransferID: transferID, Money: money})
}

func (a *Account) refuseCredit(transferID ids.AggID, reason string) error {
	return a._reg.ApplyChange(&CreditRefused{TransferID: transferID, Reason: reason})
}

// Refund returns the money of a transfer that failed. It cannot be refused, even if the account was closed meanwhile.
func (a *Account) Refund(transferID ids.AggID, money int64) error {
	return a._reg.ApplyChange(&MoneyRefunded{TransferID: transferID, Money: money})
}
