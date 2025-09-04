package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"sync"

	"github.com/yourname/gokvqueue/internal/orderedmap"
	"github.com/yourname/gokvqueue/internal/output"
	"github.com/yourname/gokvqueue/internal/proto"
)

type Service struct {
	Store *orderedmap.OrderedMap
	Out   *output.Writer
}

func NewService(store *orderedmap.OrderedMap, out *output.Writer) *Service {
	return &Service{Store: store, Out: out}
}

type Task struct {
	Msg  proto.Message
	Ack  func() error
	Nack func() error
}

func randomName() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b) + ".txt"
}

func (s *Service) Handle(ctx context.Context, t Task) {
	var err error
	defer func() {
		if err != nil {
			slog.Error("error handling command",
				slog.String("operation", string(t.Msg.Op)),
				slog.String("error", err.Error()),
			)
			if nackErr := t.Nack(); nackErr != nil {
				slog.Error("failed to nack message",
					slog.String("error", nackErr.Error()),
				)
			}
		} else {
			if ackErr := t.Ack(); ackErr != nil {
				slog.Error("failed to ack message",
					slog.Any("error", ackErr),
				)
			}
		}
	}()

	switch t.Msg.Op {
	case proto.OpAddItem:
		if t.Msg.Key == "" {
			err = fmt.Errorf("addItem requires non-empty key")
			return
		}
		s.Store.Add(t.Msg.Key, t.Msg.Value)
		slog.Info("added item",
			slog.String("key", t.Msg.Key),
			slog.String("value", t.Msg.Value),
		)

	case proto.OpDeleteItem:
		if t.Msg.Key == "" {
			err = fmt.Errorf("deleteItem requires non-empty key")
			return
		}
		deleted := s.Store.Delete(t.Msg.Key)
		if !deleted {
			slog.Warn("key not found for deletion",
				slog.String("key", t.Msg.Key),
			)
		} else {
			slog.Info("deleted item",
				slog.String("key", t.Msg.Key),
			)
		}

	case proto.OpGetItem:
		if t.Msg.Key == "" {
			err = fmt.Errorf("getItem requires non-empty key")
			return
		}
		val, ok := s.Store.Get(t.Msg.Key)
		if !ok {
			slog.Warn("key not found",
				slog.String("key", t.Msg.Key),
			)
			return
		}
		name := t.Msg.ResponseFile
		if name == "" {
			name = randomName()
		}
		select {
		case s.Out.In <- output.WriteRequest{Filename: name, Lines: []string{fmt.Sprintf("%s=%s", t.Msg.Key, val)}}:
			slog.Info("queued getItem response",
				slog.String("key", t.Msg.Key),
				slog.String("file", name),
			)
		case <-ctx.Done():
			err = fmt.Errorf("context cancelled while queuing response")
			return
		}

	case proto.OpGetAllItems:
		pairs := s.Store.Items()
		lines := make([]string, 0, len(pairs))
		for _, p := range pairs {
			lines = append(lines, fmt.Sprintf("%s=%s", p.Key, p.Value))
		}
		name := t.Msg.ResponseFile
		if name == "" {
			name = randomName()
		}
		select {
		case s.Out.In <- output.WriteRequest{Filename: name, Lines: lines}:
			slog.Info("queued getAllItems response",
				slog.Int("count", len(pairs)),
				slog.String("file", name),
			)
		case <-ctx.Done():
			err = fmt.Errorf("context cancelled while queuing response")
			return
		}

	default:
		err = fmt.Errorf("unknown operation: %v", t.Msg.Op)
		return
	}
}

func RunWorkers(ctx context.Context, n int, tasks <-chan Task, svc *Service) *sync.WaitGroup {
	wg := &sync.WaitGroup{}
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case t, ok := <-tasks:
					if !ok {
						return
					}
					svc.Handle(ctx, t)
				}
			}
		}(i)
	}
	return wg
}
