package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"trilia/internal/api"
	"trilia/internal/config"
	"trilia/internal/mongodb"
	"trilia/internal/rabbitmq"
)

func main() {
	cfg, err := config.Load()
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel})).With("service", "api")
	if err != nil {
		logger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	if err := run(cfg, logger); err != nil {
		logger.Error("API failed", "error", err)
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
	routes := api.New(repo, broker, logger)
	// Reserva parte do prazo de escrita para enviar a resposta após as operações de I/O.
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCtx, cancel := context.WithTimeout(r.Context(), cfg.HTTPWriteTimeout-cfg.HTTPWriteTimeout/10)
		defer cancel()
		routes.ServeHTTP(w, r.WithContext(requestCtx))
	})
	server := &http.Server{
		Addr:              fmt.Sprintf("%s:%d", cfg.HTTPHost, cfg.HTTPPort),
		Handler:           handler,
		MaxHeaderBytes:    16 << 10,
		ReadTimeout:       cfg.HTTPReadTimeout,
		ReadHeaderTimeout: cfg.HTTPReadTimeout,
		WriteTimeout:      cfg.HTTPWriteTimeout,
		IdleTimeout:       cfg.HTTPReadTimeout,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelError),
	}
	listener, err := net.Listen("tcp", server.Addr)
	if err != nil {
		return err
	}
	result := make(chan error, 1)
	go func() { result <- server.Serve(listener) }()
	logger.Info("API started", "address", server.Addr)
	var exitErr error
	select {
	case err := <-result:
		return err
	case <-broker.NotifyClose():
		exitErr = errors.New("RabbitMQ connection lost")
	case <-ctx.Done():
	}
	stop()
	logger.Info("API shutting down")
	shutdown, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := server.Shutdown(shutdown); err != nil {
		server.Close()
		return err
	}
	if err := <-result; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	logger.Info("API stopped")
	return exitErr
}
