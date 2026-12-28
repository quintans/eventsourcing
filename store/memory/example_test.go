package memory_test

import (
	"context"
	"fmt"

	"github.com/quintans/eventsourcing"
	"github.com/quintans/eventsourcing/store/memory"
	"github.com/quintans/eventsourcing/test"
	"github.com/quintans/eventsourcing/util/ids"
)

func Example() {
	ctx := context.Background()
	repo := memory.NewStore[ids.AggID]()
	es, _ := eventsourcing.NewEventStore[*test.Account](repo, test.NewJSONCodec())

	acc, _ := test.NewAccount("Paulo", 100)
	_ = es.Create(ctx, acc)
	_ = es.Update(ctx, acc.GetID(), func(a *test.Account) (*test.Account, error) {
		return a, a.Deposit(5)
	})

	acc, _ = es.Retrieve(ctx, acc.GetID())
	fmt.Println(acc.Balance())

	// what was saved
	events, _ := repo.GetAggregateEvents(ctx, acc.GetID(), -1)
	for _, e := range events {
		fmt.Println(e.AggregateVersion, e.Kind)
	}
	// Output:
	// 105
	// 1 AccountCreated
	// 2 MoneyDeposited
}
