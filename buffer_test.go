package main

import (
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

// verify that the counting semaphore implementation is correct
func TestCountingSemaphoreWorksConcurrently(t *testing.T) {
	var wg sync.WaitGroup
	var m sync.Mutex
	s := CountingSemaphore{
		mutex: &m,
		cond:  sync.NewCond(&m),
		count: 1,
	}

	// test concurrently
	for i := range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.wait()

			m.Lock()
			t.Logf("%d, count: %d\n", i, s.count)
			m.Unlock()

			time.Sleep(time.Second)
			s.signal()
		}()
	}
	// wait on all goroutines to finish
	wg.Wait()
}

func TestNoRequestsAreLostOrDuplicated(t *testing.T) {
	const produceAmount = 250
	var wg sync.WaitGroup

	b := InitRequestBuffer()
	created := make(map[uuid.UUID]struct{})
	seen := make(map[uuid.UUID]struct{})
	m := NewMetrics(&sync.Mutex{})

	producer := func() {
		id := uuid.New()
		created[id] = struct{}{}

		b.Produce(
			Request{
				Id:   id,
				Work: 2 * time.Millisecond,
			},
			&m,
		)
	}
	consumer := func() {
		req := b.Consume(&m)
		_, exists := seen[req.Id]
		if exists {
			t.Error("consumer read a duplicate id")
		}
		seen[req.Id] = struct{}{}
	}

	wg.Add(1)
	produceCycle := func() {
		defer wg.Done()
		for range produceAmount {
			producer() // sync
		}
	}
	wg.Add(1)
	consumeCycle := func() {
		defer wg.Done()
		for range produceAmount {
			consumer() // sync
		}
	}

	// run
	go produceCycle()
	go consumeCycle()
	wg.Wait()

	// all requests were read
	if len(seen) != len(created) {
		t.Error("amount produced does not match amount read")
	}
	for id := range created {
		_, exists := seen[id]
		if !exists {
			t.Error("a request was not read")
		}
	}
}

func TestBufferOrderIsFIFO(t *testing.T) {
	var wg sync.WaitGroup
	const produceAmount = 250

	b := InitRequestBuffer()
	outOrder := make([]uuid.UUID, 0, produceAmount)
	inOrder := make([]uuid.UUID, 0, produceAmount)
	m := NewMetrics(&sync.Mutex{})

	producer := func() {
		id := uuid.New()
		inOrder = append(inOrder, id)
		b.Produce(
			Request{
				Id:   id,
				Work: 2 * time.Millisecond,
			},
			&m,
		)
	}
	consumer := func() {
		req := b.Consume(&m)
		outOrder = append(outOrder, req.Id)
	}

	wg.Add(1)
	produceCycle := func() {
		defer wg.Done()
		for range produceAmount {
			producer() // sync
		}
	}
	wg.Add(1)
	consumeCycle := func() {
		defer wg.Done()
		for range produceAmount {
			consumer() // sync
		}
	}

	// run
	go produceCycle()
	go consumeCycle()
	wg.Wait()

	// check order
	if len(inOrder) != len(outOrder) {
		t.Fatal("Did not process all requests")
	}
	for i := range inOrder {
		if inOrder[i] != outOrder[i] {
			t.Fatalf("Did not process requests in a FIFO manner at %d", i)
		}
	}
}
