package rabbitmq

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"trilia/internal/orders"
)

var ErrUnroutable = errors.New("processing message was returned by RabbitMQ")

func (b *Broker) Publish(ctx context.Context, m orders.ProcessingMessage) error {
	if err := m.Validate(); err != nil {
		return err
	}
	body, err := json.Marshal(m)
	if err != nil {
		return errors.New("processing message encoding failed")
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	select {
	case b.slots <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	// A abertura do canal e a escrita no socket podem bloquear além do prazo definido pelo chamador.
	result := make(chan error, 1)
	go func() {
		defer func() { <-b.slots }()
		// O cancelamento HTTP isolado não deve interromper outras publicações.
		watchdog := time.AfterFunc(2*timeout, func() { b.socket.Close() })
		defer watchdog.Stop()
		result <- b.publish(ctx, body)
	}()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *Broker) publish(ctx context.Context, body []byte) error {
	ch, err := b.conn.Channel()
	if err != nil {
		return errors.New("RabbitMQ publisher channel unavailable")
	}
	defer ch.Close()
	if err := ch.Confirm(false); err != nil {
		return errors.New("publisher confirms unavailable")
	}
	returns := ch.NotifyReturn(make(chan amqp.Return, 1))
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 1))
	err = ch.PublishWithContext(ctx, "", b.queue, true, false, amqp.Publishing{
		ContentType: "application/json", DeliveryMode: amqp.Persistent, Body: body,
	})
	if err != nil {
		return errors.New("RabbitMQ publication failed")
	}
	return awaitConfirm(ctx, returns, confirms)
}

func awaitConfirm(ctx context.Context, returns <-chan amqp.Return, confirms <-chan amqp.Confirmation) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case _, ok := <-returns:
		if !ok {
			return errors.New("publisher channel closed")
		}
		return ErrUnroutable
	case ack, ok := <-confirms:
		if !ok || !ack.Ack {
			return errors.New("publication not confirmed")
		}
		// O RabbitMQ envia basic.return antes de basic.ack. Ambos podem estar no buffer.
		select {
		case _, returned := <-returns:
			if returned {
				return ErrUnroutable
			}
		default:
		}
		return nil
	}
}
