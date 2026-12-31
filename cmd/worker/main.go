package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"trilia/internal/config"
	"trilia/internal/mongodb"
	"trilia/internal/rabbitmq"
	"trilia/internal/worker"
)

func main() {
	cfg, err := config.Load()
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel})).With("service", "worker")
	if err != nil {
		logger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	if err := run(cfg, logger); err != nil {
		logger.Error("worker failed", "error", err)
		os.Exit(1)
	}
}

func run(cfg config.Config, logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	broker, err := rabbitmq.Open(ctx, cfg.RabbitMQURL, cfg.RabbitMQQueue)
	if err != nil {
		return err
	}
	defer func() {
		if err := broker.Close(cfg.ShutdownTimeout); err != nil {
			logger.Error("RabbitMQ shutdown failed")
		}
	}()
	repo, err := mongodb.Open(ctx, cfg.MongoDBURI, cfg.MongoDBDatabase, cfg.MongoDBCollection)
	if err != nil {
		return err
	}
	defer func() {
		if err := repo.Close(cfg.ShutdownTimeout); err != nil {
			logger.Error("MongoDB shutdown failed", "error", err)
		}
	}()
	processor := worker.Processor{Repo: repo, Delay: cfg.WorkerProcessingDelay}
	work, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- broker.Consume(ctx, work, logger, processor.Process) }()
	abortConsumer := func() {
		stop()
		cancel()
		// Aguarda o fechamento do canal sem prolongar indefinidamente a saída.
		select {
		case <-done:
		case <-time.After(time.Second):
			logger.Warn("consumer channel close timed out")
		}
	}
	logger.Info("worker started", "queue", cfg.RabbitMQQueue)
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	closed := broker.NotifyClose()
	for {
		select {
		case <-closed:
			abortConsumer()
			return errors.New("RabbitMQ connection lost")
		case err := <-done:
			if errors.Is(err, context.Canceled) && ctx.Err() != nil {
				return nil
			}
			return err
		case <-ticker.C:
			count, err := repo.RecoverOverdue(ctx)
			if err != nil && ctx.Err() == nil {
				logger.Error("order recovery failed")
			}
			if count > 0 {
				logger.Info("overdue simulations completed", "count", count)
			}
		case <-ctx.Done():
			logger.Info("worker draining")
			timer := time.NewTimer(cfg.ShutdownTimeout)
			defer timer.Stop()
			select {
			case err := <-done:
				if errors.Is(err, context.Canceled) {
					return nil
				}
				return err
			case <-timer.C:
				logger.Warn("worker shutdown deadline reached")
				abortConsumer()
				return nil
			}
		}
	}
}
