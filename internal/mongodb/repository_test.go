package mongodb

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/v2/bson"
	"trilia/internal/orders"
)

func TestConnectionErrors(t *testing.T) {
	if _, err := Open(context.Background(), "mongodb://user:secret@localhost:bad", "test", "test"); err == nil || err.Error() != "invalid MongoDB connection settings" {
		t.Fatal("expected sanitized failure")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := Open(ctx, "mongodb://127.0.0.1:27017", "test", "test"); !errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected cancellation: %v", err)
	}
}

func TestRepositoryIntegration(t *testing.T) {
	if os.Getenv("MONGO_INTEGRATION") != "1" {
		t.Skip("set MONGO_INTEGRATION=1 to run against MongoDB")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	r, err := Open(ctx, os.Getenv("MONGODB_URI"), os.Getenv("MONGODB_DATABASE"), "test_orders_"+uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := r.collection.Drop(cleanup); err != nil {
			t.Error("test collection cleanup failed")
		}
		if err := r.Close(5 * time.Second); err != nil {
			t.Error(err)
		}
	}()
	if err := r.initialize(ctx); err != nil {
		t.Fatal(err)
	}
	o, err := orders.New(orders.CreateInput{Product: "Café", Quantity: 2})
	if err != nil {
		t.Fatal(err)
	}
	id := o.OrderID
	if _, err := r.FindByID(ctx, id); err != orders.ErrNotFound {
		t.Fatalf("missing order: %v", err)
	}
	if err := r.MarkProcessed(ctx, id); err != orders.ErrNotFound {
		t.Fatalf("missing update: %v", err)
	}
	if err := r.Insert(ctx, o); err != nil {
		t.Fatal(err)
	}
	if err := r.Insert(ctx, o); err != orders.ErrDuplicate {
		t.Fatalf("duplicate: %v", err)
	}
	if got, err := r.FindByID(ctx, id); err != nil || got != o {
		t.Fatalf("round trip failed: %v", err)
	}
	raw, err := r.collection.FindOne(ctx, bson.M{"order_id": id}).Raw()
	if err != nil || raw.Lookup("created_at").Type != bson.TypeDateTime || raw.Lookup("quantity").Type != bson.TypeInt64 {
		t.Fatal("unexpected BSON types")
	}
	if !raw.Lookup("publication_pending").Boolean() {
		t.Fatal("missing pending marker")
	}
	if err := r.MarkProcessed(ctx, id); err != orders.ErrTransition {
		t.Fatal("skipped processing")
	}
	if err := r.StartProcessing(ctx, id, 2*time.Second); err != nil {
		t.Fatal(err)
	}
	if got, err := r.FindByID(ctx, id); err != nil || got.Status != orders.StatusProcessing {
		t.Fatal("processing not persisted")
	}
	if n, err := r.RecoverOverdue(ctx); err != nil || n != 0 {
		t.Fatalf("premature recovery: %d %v", n, err)
	}
	results := make(chan error, 8)
	for i := 0; i < cap(results); i++ {
		go func() { results <- r.MarkProcessed(ctx, id) }()
	}
	for i := 0; i < cap(results); i++ {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	if err := r.MarkPublished(ctx, id); err != nil {
		t.Fatal(err)
	}
	raw, err = r.collection.FindOne(ctx, bson.M{"order_id": id}).Raw()
	if err != nil || raw.Lookup("publication_pending").Boolean() {
		t.Fatal("pending marker not cleared")
	}
	o.Status = orders.StatusProcessed
	if got, err := r.FindByID(ctx, id); err != nil || got != o {
		t.Fatal("completion changed other fields")
	}
	if err := r.Insert(ctx, o); err != orders.ErrTransition {
		t.Error("accepted processed order")
	}
	if err := r.StartProcessing(ctx, id, time.Second); err != orders.ErrTransition {
		t.Fatal("accepted regression")
	}
	stale, err := orders.New(orders.CreateInput{Product: "stale", Quantity: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Insert(ctx, stale); err != nil {
		t.Fatal(err)
	}
	if err := r.StartProcessing(ctx, stale.OrderID, time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := r.collection.UpdateOne(ctx, bson.M{"order_id": stale.OrderID}, bson.M{"$set": bson.M{"processing_due_at": time.Unix(1, 0)}}); err != nil {
		t.Fatal("fixture failed")
	}
	if n, err := r.RecoverOverdue(ctx); err != nil || n != 1 {
		t.Fatalf("recovery: %d %v", n, err)
	}
	if got, err := r.FindByID(ctx, stale.OrderID); err != nil || got.Status != orders.StatusProcessed {
		t.Fatal("failed to recover")
	}
	if n, err := r.RecoverOverdue(ctx); err != nil || n != 0 {
		t.Fatal("repeated recovery")
	}
}

func TestRejectUnsafeConsistencyOptions(t *testing.T) {
	for _, option := range []string{"w=0", "readPreference=secondaryPreferred"} {
		t.Run(option, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			_, err := Open(ctx, "mongodb://localhost/?"+option, "test", "orders")
			if err == nil || err.Error() != "MongoDB requires acknowledged writes and primary reads" {
				t.Fatalf("expected unsafe settings to be rejected before dialing, got %v", err)
			}
		})
	}
}
