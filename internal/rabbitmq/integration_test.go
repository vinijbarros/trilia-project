package rabbitmq

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
	"trilia/internal/orders"
)

func TestRabbitMQIntegration(t *testing.T) {
	if os.Getenv("RABBITMQ_INTEGRATION") != "1" {
		t.Skip("set RABBITMQ_INTEGRATION=1 to use RabbitMQ")
	}
	ctx, stop := context.WithTimeout(context.Background(), 25*time.Second)
	defer stop()
	queue := "test." + uuid.NewString()
	dead := queue + ".dead"
	b, err := open(ctx, os.Getenv("RABBITMQ_URL"), queue, dead)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close(timeout)
	ch, err := b.conn.Channel()
	if err != nil {
		t.Fatal("test channel unavailable")
	}
	defer ch.Close()
	defer ch.QueueDelete(dead, false, false, false)
	defer ch.QueueDelete(queue, false, false, false)

	// Verifica a publicação concorrente sem depender da ordem de entrega.
	ids := map[string]bool{}
	results := make(chan error, 16)
	for i := 0; i < cap(results); i++ {
		msg := orders.ProcessingMessage{OrderID: uuid.NewString(), Status: orders.StatusProcessing}
		ids[msg.OrderID] = true
		go func() { results <- b.Publish(ctx, msg) }()
	}
	for i := 0; i < cap(results); i++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	for len(ids) > 0 {
		d := receive(t, ctx, ch, queue)
		m, err := orders.DecodeMessage(d.Body)
		if err != nil || !ids[m.OrderID] || d.DeliveryMode != amqp.Persistent {
			t.Fatal("unexpected publication")
		}
		delete(ids, m.OrderID)
		if d.Ack(false) != nil {
			t.Fatal("ack failed")
		}
	}

	// Uma mensagem inválida não deve chegar à função de persistência.
	if ch.PublishWithContext(ctx, "", queue, true, false, amqp.Publishing{Body: []byte("invalid"), DeliveryMode: amqp.Persistent}) != nil {
		t.Fatal("fixture failed")
	}
	retryID, failID := uuid.NewString(), uuid.NewString()
	for _, id := range []string{retryID, failID} {
		if err := b.Publish(ctx, orders.ProcessingMessage{OrderID: id, Status: orders.StatusProcessing}); err != nil {
			t.Fatal(err)
		}
	}
	consumeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	attempts := map[string]int{}
	go func() {
		done <- b.Consume(consumeCtx, consumeCtx, slog.Default(), func(_ context.Context, m orders.ProcessingMessage) error {
			attempts[m.OrderID]++
			if m.OrderID == retryID && attempts[m.OrderID] == 2 {
				return nil
			}
			return errors.New("temporary failure")
		})
	}()
	for _, expected := range []string{"invalid", failID} {
		d := receive(t, ctx, ch, dead)
		if expected == "invalid" {
			if string(d.Body) != "invalid" {
				t.Fatal("missing invalid body")
			}
		} else if m, err := orders.DecodeMessage(d.Body); err != nil || m.OrderID != expected {
			t.Fatal("missing exhausted message")
		}
		if d.Ack(false) != nil {
			t.Fatal("DLQ ack failed")
		}
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if len(attempts) != 2 || attempts[retryID] != 2 || attempts[failID] != 3 {
		t.Fatalf("unexpected attempts: %v", attempts)
	}
	if q, err := ch.QueueInspect(queue); err != nil || q.Messages != 0 {
		t.Fatal("queue not drained")
	}
	// Se houver cancelamento durante a persistência, a entrega deve ficar sem confirmação.
	interrupted := orders.ProcessingMessage{OrderID: uuid.NewString(), Status: orders.StatusProcessing}
	if err := b.Publish(ctx, interrupted); err != nil {
		t.Fatal(err)
	}
	interruptedCtx, interrupt := context.WithCancel(ctx)
	defer interrupt()
	err = b.Consume(interruptedCtx, interruptedCtx, slog.Default(), func(context.Context, orders.ProcessingMessage) error {
		interrupt()
		return context.Canceled
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected interruption: %v", err)
	}
	redelivery := receive(t, ctx, ch, queue)
	if m, err := orders.DecodeMessage(redelivery.Body); err != nil || m != interrupted || !redelivery.Redelivered {
		t.Fatal("missing redelivery after cancellation")
	}
	if redelivery.Ack(false) != nil {
		t.Fatal("redelivery ack failed")
	}
	if _, err := ch.QueueDelete(queue, false, false, false); err != nil {
		t.Fatal("queue removal failed")
	}
	if err := b.Publish(ctx, orders.ProcessingMessage{OrderID: retryID, Status: orders.StatusProcessing}); !errors.Is(err, ErrUnroutable) {
		t.Fatalf("missing return: %v", err)
	}
}

func receive(t *testing.T, ctx context.Context, ch *amqp.Channel, queue string) amqp.Delivery {
	t.Helper()
	for {
		d, ok, err := ch.Get(queue, false)
		if err != nil {
			t.Fatal("get failed")
		}
		if ok {
			return d
		}
		select {
		case <-ctx.Done():
			t.Fatal("delivery timeout")
		case <-time.After(50 * time.Millisecond):
		}
	}
}
