package mongodb

import (
	"context"
	"errors"
	"slices"

	"github.com/quintans/faults"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
)

func (r *EsRepository[K, PK]) createSchema(ctx context.Context) error {
	db := r.client.Database(r.dbName)
	cNames, err := db.ListCollectionNames(ctx, bson.M{
		"name": bson.M{"$in": bson.A{r.eventsCollectionName, r.snapshotsCollectionName}},
	})
	if err != nil {
		return faults.Wrapf(err, "getting collections")
	}

	cmds := []bson.D{}
	if !slices.Contains(cNames, r.eventsCollectionName) {
		cmds = append(cmds,
			bson.D{
				{Key: "create", Value: r.eventsCollectionName},
			},
			bson.D{
				{Key: "createIndexes", Value: r.eventsCollectionName},
				{Key: "indexes", Value: []bson.D{
					{
						{Key: "key", Value: bson.D{
							{Key: "aggregate_id", Value: 1},
							{Key: "migration", Value: 1},
						}},
						{Key: "name", Value: "evt_agg_id_migrated_idx"},
						{Key: "unique", Value: false},
						{Key: "background", Value: true},
					},
					{
						{Key: "key", Value: bson.D{
							{Key: "_id", Value: 1},
							{Key: "migration", Value: 1},
						}},
						{Key: "name", Value: "evt_migration_idx"},
						{Key: "unique", Value: false},
						{Key: "background", Value: true},
					},
					{
						{Key: "key", Value: bson.D{
							{Key: "aggregate_kind", Value: 1},
							{Key: "migration", Value: 1},
						}},
						{Key: "name", Value: "evt_type_migrated_idx"},
						{Key: "unique", Value: false},
						{Key: "background", Value: true},
					},
					{
						{Key: "key", Value: bson.D{
							{Key: "aggregate_id", Value: 1},
							{Key: "aggregate_version", Value: 1},
						}},
						{Key: "name", Value: "unique_aggregate_version"},
						{Key: "unique", Value: true},
						{Key: "background", Value: true},
					},
				}},
			})
	}

	// Collections created by older releases do not have it. Creating an index that exists does nothing.
	cmds = append(cmds, bson.D{
		{Key: "createIndexes", Value: r.eventsCollectionName},
		{Key: "indexes", Value: []bson.D{
			{
				{Key: "key", Value: bson.D{
					{Key: "aggregate_id", Value: 1},
					{Key: "idempotency_key", Value: 1},
				}},
				{Key: "name", Value: "unique_idempotency_key"},
				{Key: "unique", Value: true},
				{Key: "partialFilterExpression", Value: bson.D{
					{Key: "idempotency_key", Value: bson.D{{Key: "$exists", Value: true}}},
				}},
			},
		}},
	})

	if r.snapshotsCollectionName != "" && !slices.Contains(cNames, r.snapshotsCollectionName) {
		cmds = append(cmds,
			bson.D{
				{Key: "create", Value: r.snapshotsCollectionName},
			},
			bson.D{
				{Key: "createIndexes", Value: r.snapshotsCollectionName},
				{Key: "indexes", Value: []bson.D{
					{
						{Key: "key", Value: bson.D{
							{Key: "aggregate_id", Value: 1},
						}},
						{Key: "name", Value: "idx_aggregate"},
						{Key: "background", Value: true},
					},
				}},
			})
	}

	return runSchemaCommands(ctx, db, cmds)
}

const mongoNamespaceExists = 48

// runSchemaCommands runs the commands that create collections and indexes.
//
// Several instances of a service can start at the same time, and all of them find the collection missing.
// The ones that lose the race to create it must carry on, so that the collection ends up with its indexes
// even if the winner stops before creating them. Creating an index that exists does nothing.
func runSchemaCommands(ctx context.Context, db *mongo.Database, cmds []bson.D) error {
	for _, c := range cmds {
		err := db.RunCommand(ctx, c).Err()
		var cmdErr mongo.CommandError
		if errors.As(err, &cmdErr) && cmdErr.Code == mongoNamespaceExists {
			continue
		}
		if err != nil {
			return faults.Wrapf(err, "running command %+v", c)
		}
	}
	return nil
}
