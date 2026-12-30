package worker

import (
	"context"
	"errors"
	"time"

	"trilia/internal/orders"
)

type Repository interface {
	FindByID(context.Context, string) (orders.Order, error)
	StartProcessing(context.Context, string, time.Duration) error
	MarkProcessed(context.Context, string) error
}

type Processor struct {
	Repo  Repository
	Delay time.Duration
}

func (p Processor) Process(ctx context.Context, msg orders.ProcessingMessage) error {
	if err := msg.Validate(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	o, err := p.Repo.FindByID(ctx, msg.OrderID)
	if err != nil {
		return err
	}
	if o.Status == orders.StatusCreated {
		err = p.Repo.StartProcessing(ctx, msg.OrderID, p.Delay)
		if errors.Is(err, orders.ErrTransition) {
			// Outra instância pode ter iniciado ou concluído o mesmo pedido.
			o, err = p.Repo.FindByID(ctx, msg.OrderID)
		} else if err == nil {
			o.Status = orders.StatusProcessing
		}
		if err != nil {
			return err
		}
	}
	switch o.Status {
	case orders.StatusProcessed:
		return nil
	case orders.StatusProcessing:
		timer := time.NewTimer(p.Delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return p.Repo.MarkProcessed(ctx, msg.OrderID)
		}
	default:
		return orders.ErrTransition
	}
}
