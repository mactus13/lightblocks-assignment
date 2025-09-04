package server

import (
	"context"
	"testing"
	"time"

	"github.com/yourname/gokvqueue/internal/orderedmap"
	"github.com/yourname/gokvqueue/internal/output"
	"github.com/yourname/gokvqueue/internal/proto"
)

func TestHandleGetFlows(t *testing.T) {
	store := orderedmap.New()
	w := &output.Writer{OutputDir: t.TempDir(), In: make(chan output.WriteRequest)}
	svc := NewService(store, w)

	written := make(chan output.WriteRequest)
	go func() {
		for r := range w.In {
			written <- r
		}
	}()

	ctx := context.Background()

	svc.Handle(ctx, Task{Msg: proto.Message{Op: proto.OpAddItem, Key: "a", Value: "1"}, Ack: func() error { return nil }})
	go svc.Handle(ctx, Task{Msg: proto.Message{Op: proto.OpGetItem, Key: "a", ResponseFile: "one.txt"}, Ack: func() error { return nil }})
	go svc.Handle(ctx, Task{Msg: proto.Message{Op: proto.OpGetAllItems, ResponseFile: "all.txt"}, Ack: func() error { return nil }})

	seen := map[string]bool{}
	for i := 0; i < 2; i++ {
		select {
		case r := <-written:
			seen[r.Filename] = true
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for file writes")
		}
	}
	if !seen["one.txt"] || !seen["all.txt"] {
		t.Fatalf("missing writes: %+v", seen)
	}
	close(w.In)
}
