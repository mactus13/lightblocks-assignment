package main

import (
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"github.com/yourname/gokvqueue/internal/parser"
	"github.com/yourname/gokvqueue/internal/proto"
	"github.com/yourname/gokvqueue/internal/queue"
)

const (
	maxRetries = 10
	retryDelay = 2 * time.Second
)

func main() {
	var (
		rmqURL    = flag.String("rmq-url", getenv("RMQ_URL", "amqp://guest:guest@localhost:5672/"), "RabbitMQ URL")
		queueName = flag.String("queue", getenv("QUEUE", "kv-commands"), "Queue name")
		file      = flag.String("file", "", "Input file with commands (default stdin)")
		jsonLine  = flag.String("json", "", "Send a single JSON message instead of DSL input (advanced)")
		logLevel  = flag.String("log-level", getenv("LOG_LEVEL", "info"), "Log level (debug, info, warn, error)")
	)
	flag.Parse()

	logger := setupLogger(*logLevel)
	logger.Info("starting client",
		"rmq_url", *rmqURL,
		"queue", *queueName,
		"file", *file,
		"log_level", *logLevel)

	if err := validateConfig(*rmqURL, *queueName); err != nil {
		logger.Error("configuration validation failed",
			slog.String("error", err.Error()),
		)
		os.Exit(1)
	}

	r, err := connectWithRetry(*rmqURL, *queueName, logger)
	if err != nil {
		logger.Error("failed to connect to RabbitMQ after retries",
			slog.String("error", err.Error()),
			slog.String("url", *rmqURL),
		)
		os.Exit(1)
	}
	defer func() {
		r.Close()
	}()

	if *jsonLine != "" {
		msg, err := proto.Unmarshal([]byte(*jsonLine))
		if err != nil {
			logger.Error("failed to unmarshal JSON",
				slog.String("error", err.Error()),
				slog.String("json", *jsonLine),
			)
			os.Exit(1)
		}
		if err := msg.Validate(); err != nil {
			logger.Error("invalid JSON message",
				slog.String("error", err.Error()),
				slog.Any("message", msg),
			)
			os.Exit(1)
		}
		b, err := msg.Marshal()
		if err != nil {
			logger.Error("failed to marshal message",
				slog.String("error", err.Error()),
				slog.Any("message", msg),
			)
			os.Exit(1)
		}
		if err := r.PublishJSON(b); err != nil {
			logger.Error("failed to publish message",
				slog.String("error", err.Error()),
				slog.Any("message", msg),
			)
			os.Exit(1)
		}
		logger.Info("published single message",
			slog.String("operation", string(msg.Op)),
			slog.String("key", msg.Key),
		)

		return
	}

	var input io.Reader = os.Stdin
	if *file != "" {
		f, err := os.Open(*file)
		if err != nil {
			logger.Error("failed to open file",
				slog.String("error", err.Error()),
				slog.String("file", *file),
			)
			os.Exit(1)
		}
		defer func() {
			if err := f.Close(); err != nil {
				logger.Error("error closing file",
					slog.String("error", err.Error()),
				)
			}
		}()
		input = f
		logger.Info("reading from file",
			slog.String("file", *file),
		)
	} else {
		logger.Info("reading from stdin")
	}

	data, err := io.ReadAll(input)
	if err != nil {
		logger.Error("failed to read input",
			slog.String("error", err.Error()),
		)
		os.Exit(1)
	}

	msgs, err := parser.ParseStream(data)
	if err != nil {
		logger.Error("failed to parse input",
			slog.String("error", err.Error()),
		)
		os.Exit(1)
	}

	if len(msgs) == 0 {
		logger.Warn("no valid messages found in input")
		return
	}

	successCount := 0
	for i, m := range msgs {
		b, err := m.Marshal()
		if err != nil {
			logger.Error("failed to marshal message",
				slog.String("error", err.Error()),
				slog.Int("index", i),
				slog.Any("message", m),
			)
			continue
		}
		if err := r.PublishJSON(b); err != nil {
			logger.Error("failed to publish message",
				slog.String("error", err.Error()),
				slog.Int("index", i),
				slog.String("operation", string(m.Op)),
				slog.String("key", m.Key),
			)
			continue
		}
		successCount++
		logger.Debug("published message",
			slog.Int("index", i),
			slog.String("operation", string(m.Op)),
			slog.String("key", m.Key),
		)
	}

	logger.Info("publishing complete",
		slog.Int("total", len(msgs)),
		slog.Int("successful", successCount),
		slog.Int("failed", len(msgs)-successCount),
	)
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func setupLogger(level string) *slog.Logger {
	var logLevel slog.Level
	switch level {
	case "debug":
		logLevel = slog.LevelDebug
	case "info":
		logLevel = slog.LevelInfo
	case "warn":
		logLevel = slog.LevelWarn
	case "error":
		logLevel = slog.LevelError
	default:
		logLevel = slog.LevelInfo
	}

	opts := &slog.HandlerOptions{
		Level:     logLevel,
		AddSource: true,
	}

	handler := slog.NewTextHandler(os.Stdout, opts)
	return slog.New(handler)
}

func validateConfig(rmqURL, queueName string) error {
	if rmqURL == "" {
		return fmt.Errorf("rmq-url cannot be empty")
	}
	if queueName == "" {
		return fmt.Errorf("queue name cannot be empty")
	}
	return nil
}

func connectWithRetry(rmqURL, queueName string, logger *slog.Logger) (*queue.Rabbit, error) {

	for i := 0; i < maxRetries; i++ {
		logger.Info("attempting to connect to RabbitMQ",
			slog.Int("attempt", i+1),
			slog.Int("max_retries", maxRetries),
			slog.String("url", rmqURL),
		)

		r, err := queue.Dial(rmqURL, queueName)
		if err == nil {
			logger.Info("successfully connected to RabbitMQ")
			return r, nil
		}

		logger.Warn("failed to connect to RabbitMQ, retrying",
			slog.String("error", err.Error()),
			slog.Int("attempt", i+1),
			slog.String("retry_in", retryDelay.String()),
		)

		if i < maxRetries-1 {
			time.Sleep(retryDelay)
		}
	}

	return nil, fmt.Errorf("failed to connect to RabbitMQ after %d attempts", maxRetries)
}
