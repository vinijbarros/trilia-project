//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"trilia/internal/mongodb"
	"trilia/internal/orders"
	"trilia/internal/rabbitmq"
)

type project string

func (p project) compose(t *testing.T, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	flags := []string{"compose", "--env-file", "/dev/null", "-p", string(p), "-f", "../../docker-compose.yml", "-f", "compose.yaml"}
	out, err := exec.CommandContext(ctx, "docker", append(flags, args...)...).CombinedOutput()
	if err != nil {
		t.Fatalf("compose %s: %v\n%s", args[0], err, out)
	}
	return strings.TrimSpace(string(out))
}

func TestCompose(t *testing.T) {
	p := project("trilia-test-" + uuid.NewString())
	password := uuid.NewString()
	for key, value := range map[string]string{
		"HTTP_PORT": "8080", "MONGODB_DATABASE": "trilia", "MONGODB_COLLECTION": "orders",
		"RABBITMQ_QUEUE": "orders.processing", "RABBITMQ_PASSWORD": password,
		"MONGO_ROOT_PASSWORD": uuid.NewString(), "MONGO_APP_PASSWORD": password,
		"HTTP_READ_TIMEOUT": "5s", "HTTP_WRITE_TIMEOUT": "10s", "LOG_LEVEL": "INFO",
		"WORKER_PROCESSING_DELAY": "2s", "SHUTDOWN_TIMEOUT": "300ms",
	} {
		t.Setenv(key, value)
	}
	t.Logf("isolated project: %s", p)
	t.Cleanup(func() { p.compose(t, "down", "--volumes") })
	p.compose(t, "up", "--build", "-d", "--wait", "--wait-timeout", "120")
	a := api("http://" + p.compose(t, "port", "api_service", "8080"))

	brokerURL := "amqp://trilia:" + password + "@" + p.compose(t, "port", "message_broker", "5672") + "/"
	smoke(t, a)

	ids := createWhileStopped(t, p, a)
	t.Log("restart broker with queued messages and restore services")
	p.compose(t, "stop", "message_broker")
	if b, err := rabbitmq.Open(t.Context(), brokerURL, "orders.processing"); err == nil {
		b.Close(time.Second)
		t.Fatal("broker still available")
	}
	p.compose(t, "up", "-d", "--wait", "message_broker")
	p.compose(t, "up", "-d", "--no-deps", "--force-recreate", "api_service", "worker_service")
	a = api("http://" + p.compose(t, "port", "api_service", "8080"))
	a.ready(t)
	for id, product := range ids {
		a.wait(t, id, product, orders.StatusProcessed)
	}
	interruptWorker(t, p, a)
	testPersistenceFailure(t, p, a)
	testRecovery(t, p, a, password)
}

func createWhileStopped(t *testing.T, p project, a api) map[string]string {
	t.Log("invalid input and simultaneous requests with worker stopped")
	p.compose(t, "stop", "worker_service")
	if err := a.request(t.Context(), "/orders", `{"product":"invalid","quantity":0}`, 400, nil); err != nil {
		t.Fatal(err)
	}
	type result struct {
		product, id string
		err         error
	}
	results := make(chan result, 4)
	for i := 0; i < cap(results); i++ {
		go func() {
			product := fmt.Sprintf("Concurrent %d", i)
			id, err := a.create(t.Context(), product)
			results <- result{product, id, err}
		}()
	}
	ids := make(map[string]string)
	for i := 0; i < cap(results); i++ {
		r := <-results
		if r.err != nil {
			t.Fatal(r.err)
		}
		if _, exists := ids[r.id]; exists {
			t.Fatal("duplicate order ID")
		}
		ids[r.id] = r.product
		a.wait(t, r.id, r.product, orders.StatusCreated)
	}

	return ids
}

func interruptWorker(t *testing.T, p project, a api) {
	t.Log("interrupt processing and verify redelivery")
	id, err := a.create(t.Context(), "Interrupted")
	if err != nil {
		t.Fatal(err)
	}
	a.wait(t, id, "Interrupted", orders.StatusProcessing)
	p.compose(t, "stop", "worker_service")
	a.wait(t, id, "Interrupted", orders.StatusProcessing)
	p.compose(t, "start", "worker_service")
	a.wait(t, id, "Interrupted", orders.StatusProcessed)

}

func testPersistenceFailure(t *testing.T, p project, a api) {
	t.Log("persistence unavailable")
	p.compose(t, "stop", "mongodb")
	if err := a.request(t.Context(), "/ready", "", 503, nil); err != nil {
		t.Fatal(err)
	}
	if err := a.request(t.Context(), "/orders", `{"product":"offline","quantity":2}`, 503, nil); err != nil {
		t.Fatal(err)
	}
	p.compose(t, "start", "mongodb")
	a.ready(t)

}

func testRecovery(t *testing.T, p project, a api, password string) {
	// As portas publicadas podem mudar ao reiniciar o contêiner.
	dbURL := "mongodb://trilia:" + password + "@" + p.compose(t, "port", "mongodb", "27017") + "/trilia?directConnection=true"
	brokerURL := "amqp://trilia:" + password + "@" + p.compose(t, "port", "message_broker", "5672") + "/"
	t.Log("manual recovery and duplicate processing")
	p.compose(t, "stop", "worker_service")
	p.compose(t, "exec", "-T", "message_broker", "rabbitmqctl", "delete_queue", "orders.processing")
	if err := a.request(t.Context(), "/orders", `{"product":"Recovery","quantity":2}`, 503, nil); err != nil {
		t.Fatal(err)
	}
	client, err := mongo.Connect(options.Client().ApplyURI(dbURL).SetTimeout(5 * time.Second))
	if err != nil {
		t.Fatal("test database unavailable")
	}
	defer client.Disconnect(context.Background())
	collection := client.Database("trilia").Collection("orders")
	before, err := collection.CountDocuments(t.Context(), bson.M{})
	if err != nil {
		t.Fatal("order count unavailable")
	}
	if n, err := collection.CountDocuments(t.Context(), bson.M{"product": bson.M{"$in": bson.A{"invalid", "offline"}}}); err != nil || n != 0 {
		t.Fatal("rejected request left stored orders")
	}
	var pending orders.Order
	if collection.FindOne(t.Context(), bson.M{"publication_pending": true, "product": "Recovery"}).Decode(&pending) != nil || pending.Status != orders.StatusCreated {
		t.Fatal("missing pending order")
	}
	repo, err := mongodb.Open(t.Context(), dbURL, "trilia", "orders")
	if err != nil {
		t.Fatal(err)
	}
	defer repo.Close(5 * time.Second)
	broker, err := rabbitmq.Open(t.Context(), brokerURL, "orders.processing")
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close(5 * time.Second)
	msg := orders.ProcessingMessage{OrderID: pending.OrderID, Status: orders.StatusProcessing}
	if err := broker.Publish(t.Context(), msg); err != nil {
		t.Fatal(err)
	}
	if err := repo.MarkPublished(t.Context(), pending.OrderID); err != nil {
		t.Fatal(err)
	}
	p.compose(t, "start", "worker_service")
	a.wait(t, msg.OrderID, "Recovery", orders.StatusProcessed)
	if err := broker.Publish(t.Context(), msg); err != nil {
		t.Fatal(err)
	}
	// Uma entrega posterior na mesma fila comprova que o consumidor avançou.
	smoke(t, a)
	pending.Status = orders.StatusProcessed
	if got, err := repo.FindByID(t.Context(), msg.OrderID); err != nil || got != pending {
		t.Fatal("duplicate changed stored order")
	}
	if n, err := collection.CountDocuments(t.Context(), bson.M{"publication_pending": false}); err != nil || n != before+1 {
		t.Fatalf("unexpected published order count: %d", n)
	}
	if n, err := collection.CountDocuments(t.Context(), bson.M{}); err != nil || n != before+1 {
		t.Fatalf("unexpected total order count: %d", n)
	}
	// O estado final pode ficar visível antes do ACK e da atualização das métricas.
	eventually(t, 15*time.Second, func(ctx context.Context) error {
		out := p.compose(t, "exec", "-T", "message_broker", "rabbitmqctl", "-q", "list_queues", "name", "messages", "consumers", "--formatter=json")
		var queues []struct {
			Name                string
			Messages, Consumers int
		}
		if err := json.Unmarshal([]byte(out), &queues); err != nil {
			return fmt.Errorf("invalid queue metrics: %s", out)
		}
		if len(queues) != 2 {
			return fmt.Errorf("expected both queues")
		}
		for _, q := range queues {
			if q.Messages != 0 || q.Name == "orders.processing" && q.Consumers != 1 {
				return fmt.Errorf("queue not settled: %+v", q)
			}
		}
		return nil
	})
	t.Log("replay confirmed, no pending deliveries or DLQ messages")
}
