package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	HTTPHost                                       string
	HTTPPort                                       int
	HTTPReadTimeout, HTTPWriteTimeout              time.Duration
	MongoDBURI, MongoDBDatabase, MongoDBCollection string
	RabbitMQURL, RabbitMQQueue                     string
	WorkerProcessingDelay, ShutdownTimeout         time.Duration
	LogLevel                                       slog.Level
}

func Load() (Config, error) { return load(os.LookupEnv) }

func load(lookup func(string) (string, bool)) (Config, error) {
	value := func(key, fallback string) string {
		if v, ok := lookup(key); ok {
			return v
		}
		return fallback
	}
	c := Config{
		HTTPHost:          value("HTTP_HOST", "127.0.0.1"),
		MongoDBURI:        value("MONGODB_URI", ""),
		MongoDBDatabase:   value("MONGODB_DATABASE", "trilia"),
		MongoDBCollection: value("MONGODB_COLLECTION", "orders"),
		RabbitMQURL:       value("RABBITMQ_URL", ""),
		RabbitMQQueue:     value("RABBITMQ_QUEUE", "orders.processing"),
	}
	if !validURL(c.MongoDBURI, "mongodb", "mongodb+srv") {
		return Config{}, errors.New("MONGODB_URI requires a valid MongoDB URL")
	}
	if !validURL(c.RabbitMQURL, "amqp", "amqps") {
		return Config{}, errors.New("RABBITMQ_URL requires a valid AMQP URL")
	}
	if !validName(c.MongoDBDatabase, 63) || strings.Contains(c.MongoDBDatabase, ".") {
		return Config{}, errors.New("invalid MONGODB_DATABASE")
	}
	if !validName(c.MongoDBCollection, 170) || strings.HasPrefix(c.MongoDBCollection, "system.") {
		return Config{}, errors.New("invalid MONGODB_COLLECTION")
	}
	if c.RabbitMQQueue == "orders.dead-letter" || !validName(c.RabbitMQQueue, 255) || strings.HasPrefix(c.RabbitMQQueue, "amq.") {
		return Config{}, errors.New("invalid RABBITMQ_QUEUE")
	}
	if c.HTTPHost != "127.0.0.1" && c.HTTPHost != "0.0.0.0" {
		return Config{}, errors.New("HTTP_HOST must be 127.0.0.1 or 0.0.0.0")
	}
	port, err := strconv.ParseUint(value("HTTP_PORT", "8080"), 10, 16)
	if err != nil || port == 0 {
		return Config{}, errors.New("HTTP_PORT must be between 1 and 65535")
	}
	c.HTTPPort = int(port)
	for _, d := range []struct {
		key, fallback string
		target        *time.Duration
	}{
		{"HTTP_READ_TIMEOUT", "5s", &c.HTTPReadTimeout},
		{"HTTP_WRITE_TIMEOUT", "10s", &c.HTTPWriteTimeout},
		{"WORKER_PROCESSING_DELAY", "2s", &c.WorkerProcessingDelay},
		{"SHUTDOWN_TIMEOUT", "10s", &c.ShutdownTimeout},
	} {
		duration, err := time.ParseDuration(value(d.key, d.fallback))
		if err != nil || duration <= 0 {
			return Config{}, fmt.Errorf("%s must be a positive duration", d.key)
		}
		*d.target = duration
	}
	switch strings.ToUpper(value("LOG_LEVEL", "INFO")) {
	case "DEBUG":
		c.LogLevel = slog.LevelDebug
	case "INFO":
		c.LogLevel = slog.LevelInfo
	case "WARN":
		c.LogLevel = slog.LevelWarn
	case "ERROR":
		c.LogLevel = slog.LevelError
	default:
		return Config{}, errors.New("LOG_LEVEL must be DEBUG, INFO, WARN or ERROR")
	}
	return c, nil
}

func validName(name string, limit int) bool {
	if len(name) == 0 || len(name) > limit {
		return false
	}
	for _, r := range name {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("_.-", r)) {
			return false
		}
	}
	return true
}

func validURL(raw, scheme, alternateScheme string) bool {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != scheme && u.Scheme != alternateScheme) || u.Hostname() == "" ||
		strings.Contains(u.Host, ",") || strings.HasSuffix(u.Host, ":") || strings.ContainsAny(raw, "# ") {
		return false
	}
	if _, err := url.ParseQuery(u.RawQuery); err != nil {
		return false
	}
	if scheme == "amqp" && strings.Contains(strings.TrimPrefix(u.EscapedPath(), "/"), "/") {
		return false
	}
	if u.Port() != "" {
		if _, _, err := net.SplitHostPort(u.Host); err != nil {
			return false
		}
		port, err := strconv.ParseUint(u.Port(), 10, 16)
		if err != nil || port == 0 || u.Scheme == "mongodb+srv" {
			return false
		}
	}
	return true
}
