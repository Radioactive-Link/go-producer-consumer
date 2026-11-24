package main

import (
	"sync"
	"testing"
	"time"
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
		wg.Add(i)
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
