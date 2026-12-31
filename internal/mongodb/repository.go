package mongodb

import (
	"context"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"trilia/internal/orders"
)

const operationTimeout = 5 * time.Second

type Repository struct {
	client     *mongo.Client
	collection *mongo.Collection
}

func Open(ctx context.Context, uri, database, collection string) (*Repository, error) {
	opts := options.Client().ApplyURI(uri).SetTimeout(operationTimeout)
	if !opts.WriteConcern.Acknowledged() || (opts.ReadPreference != nil && opts.ReadPreference.Mode() != readpref.PrimaryMode) {
		return nil, errors.New("MongoDB requires acknowledged writes and primary reads")
	}
	client, err := mongo.Connect(opts)
	if err != nil {
		return nil, errors.New("invalid MongoDB connection settings")
	}
	repo := &Repository{client: client, collection: client.Database(database).Collection(collection)}
	if err := repo.initialize(ctx); err != nil {
		_ = repo.Close(operationTimeout)
		return nil, err
	}
	return repo, nil
}

func (r *Repository) Ping(ctx context.Context) error {
	ping, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	if err := r.client.Ping(ping, nil); err != nil {
		return failure(ping, "MongoDB ping failed")
	}
	return nil
}

func (r *Repository) initialize(ctx context.Context) error {
	if err := r.Ping(ctx); err != nil {
		return err
	}
	indexCtx, stop := context.WithTimeout(ctx, operationTimeout)
	defer stop()
	_, err := r.collection.Indexes().CreateOne(indexCtx, mongo.IndexModel{
		Keys:    bson.D{{Key: "order_id", Value: 1}},
		Options: options.Index().SetUnique(true),
	})
	if err != nil {
		return failure(indexCtx, "could not ensure unique order index")
	}
	return nil
}

func (r *Repository) Close(timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := r.client.Disconnect(ctx); err != nil {
		return failure(ctx, "MongoDB disconnect failed")
	}
	return nil
}

func failure(ctx context.Context, message string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return errors.New(message)
}

func (r *Repository) Insert(ctx context.Context, o orders.Order) error {
	if o.Status != orders.StatusCreated {
		return orders.ErrTransition
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	document := struct {
		orders.Order       `bson:",inline"`
		PublicationPending bool `bson:"publication_pending"`
	}{Order: o, PublicationPending: true}
	_, err := r.collection.InsertOne(ctx, document)
	if mongo.IsDuplicateKeyError(err) {
		return orders.ErrDuplicate
	}
	if err != nil {
		return failure(ctx, "order insertion failed")
	}
	return nil
}

func (r *Repository) FindByID(ctx context.Context, id string) (orders.Order, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	var o orders.Order
	err := r.collection.FindOne(ctx, bson.M{"order_id": id}).Decode(&o)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return orders.Order{}, orders.ErrNotFound
	}
	if err != nil {
		return orders.Order{}, failure(ctx, "order lookup failed")
	}
	return o, nil
}

func (r *Repository) StartProcessing(ctx context.Context, id string, delay time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	due := bson.M{"$add": bson.A{"$$NOW", delay.Milliseconds()}}
	result, err := r.collection.UpdateOne(ctx,
		bson.M{"order_id": id, "status": orders.StatusCreated},
		mongo.Pipeline{bson.D{{Key: "$set", Value: bson.M{"status": orders.StatusProcessing, "processing_due_at": due}}}})
	if err != nil {
		return failure(ctx, "order start failed")
	}
	if result.MatchedCount == 0 {
		return orders.ErrTransition
	}
	return nil
}

func completion() bson.M {
	return bson.M{"$set": bson.M{"status": orders.StatusProcessed}, "$unset": bson.M{"processing_due_at": ""}}
}

// A recuperação por prazo só é válida porque a simulação não tem efeitos externos.
func (r *Repository) RecoverOverdue(ctx context.Context) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	cutoff := bson.M{"$subtract": bson.A{"$$NOW", (10 * time.Second).Milliseconds()}}
	result, err := r.collection.UpdateMany(ctx, bson.M{
		"status":            orders.StatusProcessing,
		"processing_due_at": bson.M{"$type": "date"},
		"$expr":             bson.M{"$lte": bson.A{"$processing_due_at", cutoff}},
	}, completion())
	if err != nil {
		return 0, failure(ctx, "order recovery failed")
	}
	return result.ModifiedCount, nil
}

func (r *Repository) MarkProcessed(ctx context.Context, id string) error {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	result, err := r.collection.UpdateOne(ctx,
		bson.M{"order_id": id, "status": orders.StatusProcessing}, completion())
	if err != nil {
		return failure(ctx, "order completion failed")
	}
	if result.MatchedCount == 1 {
		return nil
	}
	existing, err := r.FindByID(ctx, id)
	if err != nil {
		return err
	}
	if existing.Status == orders.StatusProcessed {
		return nil
	}
	return orders.ErrTransition
}

func (r *Repository) MarkPublished(ctx context.Context, id string) error {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	result, err := r.collection.UpdateOne(ctx, bson.M{"order_id": id}, bson.M{"$set": bson.M{"publication_pending": false}})
	if err != nil {
		return failure(ctx, "publication marker update failed")
	}
	if result.MatchedCount == 0 {
		return orders.ErrNotFound
	}
	return nil
}
