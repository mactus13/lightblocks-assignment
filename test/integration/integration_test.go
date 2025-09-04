package integration

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/yourname/gokvqueue/internal/orderedmap"
	"github.com/yourname/gokvqueue/internal/output"
	"github.com/yourname/gokvqueue/internal/proto"
	"github.com/yourname/gokvqueue/internal/queue"
	"github.com/yourname/gokvqueue/internal/server"
)

func TestIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	rmqURL := getEnv("RMQ_URL", "amqp://guest:guest@localhost:5672/")
	queueName := "test-kv-commands"
	outputDir := t.TempDir()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}))

	t.Run("BasicOperations", func(t *testing.T) {
		testBasicOperations(t, rmqURL, queueName, outputDir, logger)
	})

	t.Run("ConcurrentOperations", func(t *testing.T) {
		testConcurrentOperations(t, rmqURL, queueName, outputDir, logger)
	})

	t.Run("ErrorHandling", func(t *testing.T) {
		testErrorHandling(t, rmqURL, queueName, outputDir, logger)
	})
}

func testBasicOperations(t *testing.T, rmqURL, queueName, outputDir string, logger *slog.Logger) {
	r, err := queue.Dial(rmqURL, queueName)
	if err != nil {
		t.Fatalf("Failed to connect to RabbitMQ: %v", err)
	}
	defer r.Close()

	store := orderedmap.New()
	writer, err := output.NewWriter(outputDir)
	if err != nil {
		t.Fatalf("Failed to create output writer: %v", err)
	}
	go writer.Run()
	svc := server.NewService(store, writer)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	tasks := make(chan server.Task)
	wg := server.RunWorkers(ctx, 2, tasks, svc)

	go func() {
		deliveries, err := r.Consume()
		if err != nil {
			logger.Error("Failed to consume messages",
				slog.Any("error", err),
			)
			return
		}

		for d := range deliveries {
			msg, err := proto.Unmarshal(d.Body)
			if err != nil {
				logger.Error("Failed to unmarshal message",
					slog.Any("error", err),
				)
				d.Ack(false)
				continue
			}
			if err := msg.Validate(); err != nil {
				logger.Error("Invalid message",
					slog.Any("error", err),
				)
				d.Ack(false)
				continue
			}

			select {
			case tasks <- server.Task{
				Msg:  msg,
				Ack:  func() error { return d.Ack(false) },
				Nack: func() error { return d.Nack(false, false) },
			}:
			case <-ctx.Done():
				return
			}
		}
	}()

	testCases := []struct {
		name     string
		msg      proto.Message
		expected string
	}{
		{
			name:     "AddItem",
			msg:      proto.Message{Op: proto.OpAddItem, Key: "test1", Value: "value1"},
			expected: "",
		},
		{
			name:     "GetItem",
			msg:      proto.Message{Op: proto.OpGetItem, Key: "test1", ResponseFile: "test1.txt"},
			expected: "test1=value1\n",
		},
		{
			name:     "AddAnotherItem",
			msg:      proto.Message{Op: proto.OpAddItem, Key: "test2", Value: "value2"},
			expected: "",
		},
		{
			name:     "GetAllItems",
			msg:      proto.Message{Op: proto.OpGetAllItems, ResponseFile: "all.txt"},
			expected: "test1=value1\ntest2=value2\n",
		},
		{
			name:     "DeleteItem",
			msg:      proto.Message{Op: proto.OpDeleteItem, Key: "test1"},
			expected: "",
		},
		{
			name:     "GetAllItemsAfterDelete",
			msg:      proto.Message{Op: proto.OpGetAllItems, ResponseFile: "after_delete.txt"},
			expected: "test2=value2\n",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			body, err := tc.msg.Marshal()
			if err != nil {
				t.Fatalf("Failed to marshal message: %v", err)
			}

			if err := r.PublishJSON(body); err != nil {
				t.Fatalf("Failed to publish message: %v", err)
			}

			time.Sleep(100 * time.Millisecond)

			if tc.expected != "" {
				filePath := filepath.Join(outputDir, tc.msg.ResponseFile)
				content, err := os.ReadFile(filePath)
				if err != nil {
					t.Fatalf("Failed to read output file %s: %v", filePath, err)
				}
				if string(content) != tc.expected {
					t.Errorf("Expected %q, got %q", tc.expected, string(content))
				}
			}
		})
	}

	cancel()
	wg.Wait()
}

func testConcurrentOperations(t *testing.T, rmqURL, queueName, outputDir string, logger *slog.Logger) {
	r, err := queue.Dial(rmqURL, queueName)
	if err != nil {
		t.Fatalf("Failed to connect to RabbitMQ: %v", err)
	}
	defer r.Close()

	store := orderedmap.New()
	writer, err := output.NewWriter(outputDir)
	if err != nil {
		t.Fatalf("Failed to create output writer: %v", err)
	}
	go writer.Run()
	svc := server.NewService(store, writer)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	tasks := make(chan server.Task)
	wg := server.RunWorkers(ctx, 4, tasks, svc)

	go func() {
		deliveries, err := r.Consume()
		if err != nil {
			logger.Error("Failed to consume messages",
				slog.Any("error", err),
			)
			return
		}

		for d := range deliveries {
			msg, err := proto.Unmarshal(d.Body)
			if err != nil {
				logger.Error("Failed to unmarshal message",
					slog.Any("error", err),
				)
				d.Ack(false)
				continue
			}
			if err := msg.Validate(); err != nil {
				logger.Error("Invalid message",
					slog.Any("error", err),
				)
				d.Ack(false)
				continue
			}

			select {
			case tasks <- server.Task{
				Msg:  msg,
				Ack:  func() error { return d.Ack(false) },
				Nack: func() error { return d.Nack(false, false) },
			}:
			case <-ctx.Done():
				return
			}
		}
	}()

	numOperations := 50
	for i := 0; i < numOperations; i++ {
		key := fmt.Sprintf("key%d", i)
		value := fmt.Sprintf("value%d", i)

		msg := proto.Message{
			Op:    proto.OpAddItem,
			Key:   key,
			Value: value,
		}

		body, err := msg.Marshal()
		if err != nil {
			t.Fatalf("Failed to marshal message: %v", err)
		}

		if err := r.PublishJSON(body); err != nil {
			t.Fatalf("Failed to publish message: %v", err)
		}
	}

	time.Sleep(2 * time.Second)

	if store.Len() != numOperations {
		t.Errorf("Expected %d items, got %d", numOperations, store.Len())
	}

	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("key%d", i)
		msg := proto.Message{
			Op:           proto.OpGetItem,
			Key:          key,
			ResponseFile: fmt.Sprintf("get_%d.txt", i),
		}

		body, err := msg.Marshal()
		if err != nil {
			t.Fatalf("Failed to marshal message: %v", err)
		}

		if err := r.PublishJSON(body); err != nil {
			t.Fatalf("Failed to publish message: %v", err)
		}
	}

	time.Sleep(1 * time.Second)

	for i := 0; i < 10; i++ {
		filePath := filepath.Join(outputDir, fmt.Sprintf("get_%d.txt", i))
		content, err := os.ReadFile(filePath)
		if err != nil {
			t.Errorf("Failed to read output file %s: %v", filePath, err)
			continue
		}
		expected := fmt.Sprintf("key%d=value%d\n", i, i)
		if string(content) != expected {
			t.Errorf("Expected %q, got %q", expected, string(content))
		}
	}

	cancel()
	wg.Wait()
}

func testErrorHandling(t *testing.T, rmqURL, queueName, outputDir string, logger *slog.Logger) {
	r, err := queue.Dial(rmqURL, queueName)
	if err != nil {
		t.Fatalf("Failed to connect to RabbitMQ: %v", err)
	}
	defer r.Close()

	store := orderedmap.New()
	writer, err := output.NewWriter(outputDir)
	if err != nil {
		t.Fatalf("Failed to create output writer: %v", err)
	}
	go writer.Run()
	svc := server.NewService(store, writer)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	tasks := make(chan server.Task)
	wg := server.RunWorkers(ctx, 2, tasks, svc)

	go func() {
		deliveries, err := r.Consume()
		if err != nil {
			logger.Error("Failed to consume messages",
				slog.Any("error", err),
			)
			return
		}

		for d := range deliveries {
			msg, err := proto.Unmarshal(d.Body)
			if err != nil {
				logger.Error("Failed to unmarshal message",
					slog.Any("error", err),
				)
				d.Ack(false)
				continue
			}
			if err := msg.Validate(); err != nil {
				logger.Error("Invalid message",
					slog.Any("error", err),
				)
				d.Ack(false)
				continue
			}

			select {
			case tasks <- server.Task{
				Msg:  msg,
				Ack:  func() error { return d.Ack(false) },
				Nack: func() error { return d.Nack(false, false) },
			}:
			case <-ctx.Done():
				return
			}
		}
	}()

	errorCases := []struct {
		name string
		msg  proto.Message
	}{
		{
			name: "EmptyKeyAdd",
			msg:  proto.Message{Op: proto.OpAddItem, Key: "", Value: "value"},
		},
		{
			name: "EmptyKeyDelete",
			msg:  proto.Message{Op: proto.OpDeleteItem, Key: ""},
		},
		{
			name: "EmptyKeyGet",
			msg:  proto.Message{Op: proto.OpGetItem, Key: ""},
		},
		{
			name: "NonExistentKeyGet",
			msg:  proto.Message{Op: proto.OpGetItem, Key: "nonexistent", ResponseFile: "nonexistent.txt"},
		},
		{
			name: "NonExistentKeyDelete",
			msg:  proto.Message{Op: proto.OpDeleteItem, Key: "nonexistent"},
		},
	}

	for _, tc := range errorCases {
		t.Run(tc.name, func(t *testing.T) {
			body, err := tc.msg.Marshal()
			if err != nil {
				t.Fatalf("Failed to marshal message: %v", err)
			}

			if err := r.PublishJSON(body); err != nil {
				t.Fatalf("Failed to publish message: %v", err)
			}

			time.Sleep(100 * time.Millisecond)

			if tc.name == "NonExistentKeyGet" {
				filePath := filepath.Join(outputDir, tc.msg.ResponseFile)
				if _, err := os.Stat(filePath); err == nil {
					t.Errorf("Expected no output file for non-existent key, but file exists: %s", filePath)
				}
			}
		})
	}

	cancel()
	wg.Wait()
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
