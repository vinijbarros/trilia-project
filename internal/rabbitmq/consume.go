package rabbitmq

import (
	"context"
	"errors"
	"log/slog"

	"trilia/internal/orders"
)

// Consume confirma a entrega somente após a função persist concluir a gravação com sucesso.
// Quem chama Consume deve respeitar o cancelamento e limitar o tempo das operações de persistência.
func (b *Broker) Consume(ctx context.Context, logger *slog.Logger, persist func(context.Context, orders.ProcessingMessage) error) error {
	if persist == nil {
		return errors.New("missing persistence callback")
	}
	ch, err := b.conn.Channel()
	if err != nil {
		return errors.New("RabbitMQ consumer channel unavailable")
	}
	defer ch.Close()
	if err := ch.Qos(1, 0, false); err != nil {
		return errors.New("consumer prefetch setup failed")
	}
	deliveries, err := ch.Consume(b.queue, "", false, false, false, false, nil)
	if err != nil {
		return errors.New("RabbitMQ subscription failed")
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case d, ok := <-deliveries:
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if !ok {
				return errors.New("RabbitMQ delivery stream closed")
			}
			msg, err := orders.DecodeMessage(d.Body)
			switch {
			case err != nil:
				logger.Warn("rejecting invalid processing message")
				err = d.Reject(false)
			default:
				err = persist(ctx, msg)
				if ctx.Err() != nil {
					return ctx.Err()
				}
				switch {
				case err == nil:
					err = d.Ack(false)
				case errors.Is(err, orders.ErrNotFound), errors.Is(err, orders.ErrTransition):
					logger.Warn("rejecting permanent order failure", "order_id", msg.OrderID)
					err = d.Reject(false)
				default:
					logger.Warn("transient order failure; broker retry limit applies", "order_id", msg.OrderID)
					err = d.Reject(true)
				}
			}
			if err != nil {
				return errors.New("RabbitMQ delivery settlement failed")
			}
		}
	}
}
