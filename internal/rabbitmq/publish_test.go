package rabbitmq

import (
	"context"
	"errors"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestConfirm(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	returns := make(chan amqp.Return, 1)
	confirms := make(chan amqp.Confirmation, 1)
	returns <- amqp.Return{}
	confirms <- amqp.Confirmation{Ack: true}
	if !errors.Is(awaitConfirm(ctx, returns, confirms), ErrUnroutable) {
		t.Fatal("accepted a returned message")
	}
	confirms = make(chan amqp.Confirmation, 1)
	confirms <- amqp.Confirmation{Ack: false}
	if awaitConfirm(ctx, nil, confirms) == nil {
		t.Fatal("accepted nack")
	}
	close(confirms)
	if awaitConfirm(ctx, nil, confirms) == nil {
		t.Fatal("accepted channel closure")
	}
	expired, stop := context.WithTimeout(ctx, 0)
	defer stop()
	if !errors.Is(awaitConfirm(expired, nil, nil), context.DeadlineExceeded) {
		t.Fatal("missing timeout")
	}
}
