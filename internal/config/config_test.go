package config

import (
	"log/slog"
	"strings"
	"testing"
	"time"
)

func fromMap(env map[string]string) (Config, error) {
	return load(func(key string) (string, bool) { v, ok := env[key]; return v, ok })
}

func TestDefaults(t *testing.T) {
	env := map[string]string{"MONGODB_URI": "mongodb://localhost", "RABBITMQ_URL": "amqp://localhost"}
	got, err := fromMap(env)
	if err != nil {
		t.Fatal(err)
	}
	want := Config{
		HTTPHost: "127.0.0.1", HTTPPort: 8080, HTTPReadTimeout: 5 * time.Second, HTTPWriteTimeout: 10 * time.Second,
		MongoDBURI: env["MONGODB_URI"], MongoDBDatabase: "trilia", MongoDBCollection: "orders",
		RabbitMQURL: env["RABBITMQ_URL"], RabbitMQQueue: "orders.processing",
		WorkerProcessingDelay: 2 * time.Second, ShutdownTimeout: 10 * time.Second, LogLevel: slog.LevelInfo,
	}
	if got != want {
		t.Error("unexpected defaults")
	}
}

func TestLoadEnvironment(t *testing.T) {
	env := map[string]string{
		"HTTP_HOST": "0.0.0.0", "HTTP_PORT": "65535", "HTTP_READ_TIMEOUT": "250ms", "HTTP_WRITE_TIMEOUT": "1m",
		"MONGODB_URI": "mongodb+srv://cluster.example.org", "MONGODB_DATABASE": "shop", "MONGODB_COLLECTION": "sales",
		"RABBITMQ_URL": "amqps://broker:5671/%2F", "RABBITMQ_QUEUE": "orders.new",
		"WORKER_PROCESSING_DELAY": "3s", "SHUTDOWN_TIMEOUT": "8s", "LOG_LEVEL": "debug",
	}
	for key, v := range env {
		t.Setenv(key, v)
	}
	got, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	want := Config{
		HTTPHost: "0.0.0.0", HTTPPort: 65535, HTTPReadTimeout: 250 * time.Millisecond, HTTPWriteTimeout: time.Minute,
		MongoDBURI: env["MONGODB_URI"], MongoDBDatabase: "shop", MongoDBCollection: "sales",
		RabbitMQURL: env["RABBITMQ_URL"], RabbitMQQueue: "orders.new",
		WorkerProcessingDelay: 3 * time.Second, ShutdownTimeout: 8 * time.Second, LogLevel: slog.LevelDebug,
	}
	if got != want {
		t.Error("environment overrides were not applied")
	}
}

func TestInvalidConfiguration(t *testing.T) {
	for key, values := range map[string][]string{
		"HTTP_HOST":         {"", "bad"},
		"HTTP_PORT":         {"", "0", "65536", "-1", "http"},
		"HTTP_READ_TIMEOUT": {"", "-1s"}, "HTTP_WRITE_TIMEOUT": {"0s", "5"},
		"WORKER_PROCESSING_DELAY": {"0", "oops"}, "SHUTDOWN_TIMEOUT": {"-2s", " "},
		"LOG_LEVEL":          {"", "trace", "info+3"},
		"MONGODB_URI":        {"", "mongodb://", "https://host", "mongodb://user:secret@host:bad", "mongodb+srv://host:123", "mongodb://host:0"},
		"MONGODB_DATABASE":   {"", "a.b", strings.Repeat("x", 64)},
		"MONGODB_COLLECTION": {" ", "system.users", "a$b"},
		"RABBITMQ_URL":       {"", "amqp://:123", "amqp://host:65536", "amqp://user:secret@host/%zz", "amqp://host/a/b", "amqp://host?x=%zz", "http://host"},
		"RABBITMQ_QUEUE":     {"", "orders.dead-letter", "amq.test", strings.Repeat("q", 256)},
	} {
		t.Run(key, func(t *testing.T) {
			for i, v := range values {
				env := map[string]string{"MONGODB_URI": "mongodb://localhost", "RABBITMQ_URL": "amqp://localhost"}
				env[key] = v
				got, err := fromMap(env)
				if got != (Config{}) || err == nil || !strings.Contains(err.Error(), key) || strings.Contains(err.Error(), "secret") {
					t.Errorf("case %d: expected a sanitized error and zero configuration", i)
				}
			}
		})
	}
}

func TestMissingURLs(t *testing.T) {
	for _, key := range []string{"MONGODB_URI", "RABBITMQ_URL"} {
		env := map[string]string{"MONGODB_URI": "mongodb://localhost", "RABBITMQ_URL": "amqp://localhost"}
		delete(env, key)
		if _, err := fromMap(env); err == nil || !strings.Contains(err.Error(), key) {
			t.Errorf("missing %s was not reported", key)
		}
	}
}

func TestInvalidEndpointAuthority(t *testing.T) {
	for _, url := range []string{"amqp://broker:123:5672", "amqp://user:secret@broker:123:5672", "amqp://[::1]:0"} {
		if _, err := fromMap(map[string]string{"MONGODB_URI": "mongodb://localhost", "RABBITMQ_URL": url}); err == nil || strings.Contains(err.Error(), "secret") {
			t.Error("invalid broker address must be rejected without credentials")
		}
	}
}

func TestLogLevels(t *testing.T) {
	for name, want := range map[string]slog.Level{"Debug": slog.LevelDebug, "info": slog.LevelInfo, "WARN": slog.LevelWarn, "error": slog.LevelError} {
		c, err := fromMap(map[string]string{"MONGODB_URI": "mongodb://[::1]:27017", "RABBITMQ_URL": "amqps://[::1]:5671", "LOG_LEVEL": name})
		if err != nil || c.LogLevel != want {
			t.Errorf("level %q: got %v, err %v", name, c.LogLevel, err)
		}
	}
}
