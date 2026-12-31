package rabbitmq

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
	"trilia/internal/orders"
)

type recorder struct{ calls string }

func (r *recorder) Ack(_ uint64, _ bool) error { r.calls += "ack"; return nil }
func (r *recorder) Reject(_ uint64, requeue bool) error {
	if requeue {
		r.calls += "retry"
	} else {
		r.calls += "reject"
	}
	return nil
}
func (r *recorder) Nack(uint64, bool, bool) error { panic("unexpected nack") }

func TestSettlement(t *testing.T) {
	const valid = `{"order_id":"f29c6c11-3ce0-4ce5-8f20-0840f3d88999","status":"PROCESSANDO"}`
	for _, tc := range []struct {
		body string
		err  error
		want string
	}{
		{"{", nil, "reject"},
		{`{"order_id":"bad","status":"PROCESSANDO"}`, nil, "reject"},
		{`{"order_id":"f29c6c11-3ce0-4ce5-8f20-0840f3d88999","status":"CRIADO"}`, nil, "reject"},
		{valid, nil, "persist ack"},
		{valid, orders.ErrNotFound, "persist reject"},
		{valid, orders.ErrTransition, "persist reject"},
		{valid, errors.New("offline"), "persist retry"},
		{valid, context.Canceled, "persist "},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		r := new(recorder)
		d := amqp.Delivery{Body: []byte(tc.body), Acknowledger: r}
		err := settle(ctx, slog.Default(), d, func(context.Context, orders.ProcessingMessage) error {
			r.calls += "persist "
			if tc.err == context.Canceled {
				cancel()
			}
			return tc.err
		})
		cancel()
		if r.calls != tc.want || ((err != nil) != (tc.err == context.Canceled)) {
			t.Fatalf("got %q %v, want %q", r.calls, err, tc.want)
		}
	}
}

type failedAck struct{ recorder }

func (*failedAck) Ack(uint64, bool) error { return errors.New("private transport details") }

func TestLostAcknowledgment(t *testing.T) {
	ack := new(failedAck)
	d := amqp.Delivery{Acknowledger: ack, Body: []byte(`{"order_id":"f29c6c11-3ce0-4ce5-8f20-0840f3d88999","status":"PROCESSANDO"}`)}
	persisted := false
	err := settle(t.Context(), slog.Default(), d, func(context.Context, orders.ProcessingMessage) error {
		persisted = true
		return nil
	})
	if !persisted || err == nil || strings.Contains(err.Error(), "private") || ack.calls != "" {
		t.Fatal("lost ACK must propagate safely without a second settlement")
	}
}
