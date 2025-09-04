package orderedmap

import (
	"runtime"
	"sync"
	"testing"
)

func TestBasic(t *testing.T) {
	m := New()
	m.Add("a", "1")
	m.Add("b", "2")
	m.Add("a", "x")
	if v, ok := m.Get("a"); !ok || v != "x" {
		t.Fatalf("expected x, ok=true; got %q, %v", v, ok)
	}
	if n := m.Len(); n != 2 {
		t.Fatalf("expected len 2, got %d", n)
	}
	pairs := m.Items()
	if len(pairs) != 2 || pairs[0].Key != "a" || pairs[1].Key != "b" {
		t.Fatalf("order wrong: %+v", pairs)
	}
	if !m.Delete("a") || m.Delete("a") {
		t.Fatalf("delete semantics wrong")
	}
}

func TestConcurrent(t *testing.T) {
	m := New()
	N := 1000
	wg := sync.WaitGroup{}
	wg.Add(3)

	go func() {
		defer wg.Done()
		for i := 0; i < N; i++ {
			m.Add("k", "v")
		}
		for i := 0; i < N; i++ {
			m.Add("x", "v")
		}
	}()

	go func() {
		defer wg.Done()
		for i := 0; i < N; i++ {
			m.Delete("x")
			m.Add("x", "v")
		}
	}()

	go func() {
		defer wg.Done()
		for i := 0; i < N; i++ {
			m.Get("k")
			_ = m.Items()
		}
	}()

	wg.Wait()
	runtime.GC()
}
