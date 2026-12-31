package rabbitmq

import (
	"context"
	"errors"
	"net"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const timeout = 5 * time.Second

type Broker struct {
	conn   *amqp.Connection
	socket net.Conn
	queue  string
	slots  chan struct{}
}

func Open(ctx context.Context, url, queue string) (*Broker, error) {
	return open(ctx, url, queue, "orders.dead-letter")
}

func open(ctx context.Context, url, queue, dead string) (*Broker, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var stop func() bool
	var transport net.Conn
	conn, err := amqp.DialConfig(url, amqp.Config{
		Heartbeat: 10 * time.Second,
		Dial: func(network, address string) (net.Conn, error) {
			socket, err := new(net.Dialer).DialContext(ctx, network, address)
			if err != nil {
				return nil, err
			}
			// O prazo também abrange a negociação AMQP e as chamadas síncronas de configuração das filas.
			transport = socket
			stop = context.AfterFunc(ctx, func() { socket.Close() })
			return socket, nil
		},
	})
	if err != nil {
		if transport != nil {
			transport.Close()
		}
		return nil, errors.New("RabbitMQ connection failed")
	}
	defer stop()
	ch, err := conn.Channel()
	if err == nil {
		_, err = ch.QueueDeclare(dead, true, false, false, false, amqp.Table{"x-queue-type": "quorum"})
		if err == nil {
			_, err = ch.QueueDeclare(queue, true, false, false, false, amqp.Table{
				"x-queue-type":              "quorum",
				"x-dead-letter-exchange":    "",
				"x-dead-letter-routing-key": dead,
				"x-dead-letter-strategy":    "at-least-once",
				"x-overflow":                "reject-publish",
				"x-delivery-limit":          int32(2),
				"x-delayed-retry-type":      "failed",
				"x-delayed-retry-min":       int32(1000),
				"x-delayed-retry-max":       int32(2000),
			})
		}
		if closeErr := ch.Close(); err == nil {
			err = closeErr
		}
	}
	if err != nil || ctx.Err() != nil {
		conn.CloseDeadline(time.Now().Add(timeout))
		return nil, errors.New("RabbitMQ queue setup failed")
	}
	return &Broker{conn: conn, socket: transport, queue: queue, slots: make(chan struct{}, 8)}, nil
}

func (b *Broker) NotifyClose() <-chan *amqp.Error {
	return b.conn.NotifyClose(make(chan *amqp.Error, 1))
}

func (b *Broker) Close(limit time.Duration) error {
	if err := b.conn.CloseDeadline(time.Now().Add(limit)); err != nil && !errors.Is(err, amqp.ErrClosed) {
		return errors.New("RabbitMQ shutdown failed")
	}
	return nil
}

func (b *Broker) Connected() bool {
	return !b.conn.IsClosed()
}
