package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"trilia/internal/config"
	"trilia/internal/mongodb"
	"trilia/internal/rabbitmq"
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
	repo, err := mongodb.Open(ctx, cfg.MongoDBURI, cfg.MongoDBDatabase, cfg.MongoDBCollection)
	if err != nil {
		return err
	}
	defer func() {
		if err := repo.Close(cfg.ShutdownTimeout); err != nil {
			logger.Error("MongoDB shutdown failed", "error", err)
		}
	}()
	broker, err := rabbitmq.Open(ctx, cfg.RabbitMQURL, cfg.RabbitMQQueue)
	if err != nil {
		return err
	}
	defer func() {
		if err := broker.Close(cfg.ShutdownTimeout); err != nil {
			logger.Error("RabbitMQ shutdown failed")
		}
	}()
	logger.Info("worker started")
	select {
	case <-broker.NotifyClose():
		return errors.New("RabbitMQ connection lost")
	case <-ctx.Done():
	}
	logger.Info("worker stopped")
	return nil
}
