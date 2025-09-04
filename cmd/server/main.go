package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"github.com/yourname/gokvqueue/internal/orderedmap"
	"github.com/yourname/gokvqueue/internal/output"
	"github.com/yourname/gokvqueue/internal/proto"
	"github.com/yourname/gokvqueue/internal/queue"
	"github.com/yourname/gokvqueue/internal/server"
)

const (
	maxRetries = 30
	retryDelay = 2 * time.Second
)

func main() {
	var (
		rmqURL    = flag.String("rmq-url", getenv("RMQ_URL", "amqp://guest:guest@localhost:5672/"), "RabbitMQ URL")
		queueName = flag.String("queue", getenv("QUEUE", "kv-commands"), "Queue name")
		workers   = flag.Int("workers", getenvInt("WORKERS", runtime.NumCPU()), "Number of workers")
		outDir    = flag.String("output-dir", getenv("OUTPUT_DIR", "./outputs"), "Output directory for get* results")
		logLevel  = flag.String("log-level", getenv("LOG_LEVEL", "info"), "Log level (debug, info, warn, error)")
	)
	flag.Parse()

	logger := setupLogger(*logLevel)
	logger.Info("starting server",
		"rmq_url", *rmqURL,
		"queue", *queueName,
		"workers", *workers,
		"output_dir", *outDir,
		"log_level", *logLevel)

	if err := validateConfig(*rmqURL, *queueName, *outDir, *workers); err != nil {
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

	deliveries, err := r.Consume()
	if err != nil {
		logger.Error("failed to start consuming messages",
			slog.String("error", err.Error()),
		)
		os.Exit(1)
	}

	writer, err := output.NewWriter(*outDir)
	if err != nil {
		logger.Error("failed to create output writer",
			slog.String("error", err.Error()),
			slog.String("output_dir", *outDir),
		)
		os.Exit(1)
	}
	go writer.Run()

	store := orderedmap.New()
	svc := server.NewService(store, writer)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	tasks := make(chan server.Task)

	wg := server.RunWorkers(ctx, *workers, tasks, svc)

	go func() {
		defer close(tasks)
		for d := range deliveries {
			msg, err := proto.Unmarshal(d.Body)
			if err != nil {
				logger.Error("failed to unmarshal message",
					slog.String("error", err.Error()),
					slog.String("body", string(d.Body)),
				)
				if ackErr := d.Ack(false); ackErr != nil {
					logger.Error("failed to ack bad message",
						slog.String("error", ackErr.Error()),
					)
				}
				continue
			}
			if err := msg.Validate(); err != nil {
				logger.Error("invalid message",
					slog.String("error", err.Error()),
					slog.Any("message", msg),
				)
				if ackErr := d.Ack(false); ackErr != nil {
					logger.Error("failed to ack invalid message",
						slog.String("error", ackErr.Error()),
					)
				}
				continue
			}

			select {
			case tasks <- server.Task{
				Msg:  msg,
				Ack:  func() error { return d.Ack(false) },
				Nack: func() error { return d.Nack(false, false) },
			}:
				logger.Debug("queued task",
					slog.String("operation", string(msg.Op)),
					slog.String("key", msg.Key),
				)
			case <-ctx.Done():
				logger.Info("context cancelled, stopping message processing")
				return
			}
		}
	}()

	<-ctx.Done()
	logger.Info("shutdown signal received, waiting for workers to finish")
	wg.Wait()
	logger.Info("server shutdown complete")
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func getenvInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		var x int
		_, err := fmt.Sscanf(v, "%d", &x)
		if err == nil {
			return x
		}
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

func validateConfig(rmqURL, queueName, outDir string, workers int) error {
	if rmqURL == "" {
		return fmt.Errorf("rmq-url cannot be empty")
	}
	if queueName == "" {
		return fmt.Errorf("queue name cannot be empty")
	}
	if workers <= 0 {
		return fmt.Errorf("workers must be positive, got %d", workers)
	}
	if outDir == "" {
		return fmt.Errorf("output directory cannot be empty")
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
