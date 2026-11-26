package main

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/google/uuid"
)

const requestAmount uint = 30

func makeProducer(gen *rand.Rand, wg *sync.WaitGroup, buf *RequestBuffer) func() {
	min, max := 1, 5 // time range in seconds
	wg.Add(1)
	return func() {
		defer wg.Done()

		for range requestAmount {
			// fmt.Println("[PRODUCER] Generating a request")
			// generate a request with a random workload
			req := Request{
				Work:    time.Duration(min+gen.IntN(max-min+1)) * time.Second,
				Created: time.Now(),
			}

			before := time.Now()
			buf.Produce(req)
			// block detection rule: produced had to block if it had to wait 10+ milliseconds
			if waited := time.Since(before); waited > 10*time.Millisecond {
				// no lock since there is only one producer
				totalProducerBlockedTime += waited
			}
			time.Sleep(20 * time.Millisecond)
		}

		// assumption: there is only one producer. Multiple producers will require a
		//   separate wait group so that the "poison" is only added after all requests
		//   have been pushed.
		// once all requests are sent, terminate workers.
		// since the buffer is FIFO, this does not leave any unprocessed requests in the queue.
		buf.Produce(Request{
			Poison: true,
		})
	}
}

func makeConsumer(wg *sync.WaitGroup, buf *RequestBuffer) func() {
	wg.Add(1)
	return func() {
		defer wg.Done()
		// id for this consumer
		id := uuid.New()

		for {
			req := buf.Consume()
			queueWaitTime := time.Since(req.Created)
			if req.Poison {
				propagateTermination(buf)
				fmt.Printf("[CONSUMER %s]: exiting, received kill signal\n", id)
				break
			}
			// fmt.Printf("[CONSUMER %s]: Processing request\n", id)
			time.Sleep(req.Work)
			// fmt.Printf("[CONSUMER %s]: Done processing request\n", id)
			turnaroundTime := time.Since(req.Created)

			// report metrics safely
			timeMutex.Lock()
			totalWaitTime += queueWaitTime
			totalTurnaroundTime += turnaroundTime
			timeMutex.Unlock()
		}
	}
}

func propagateTermination(buf *RequestBuffer) {
	buf.Produce(Request{
		Poison: true,
	})
}

func main() {
	experiments := []int{1, 2, 3, 4, 5, 10, 15, 20, 25, 30, 31}
	for _, ncs := range experiments {
		fmt.Printf("\nBeginning experiment. numConsumers=%d\n", ncs)
		clearMetrics()

		workGenerator := rand.New(rand.NewPCG(4, 2))

		var wg sync.WaitGroup
		buf := InitRequestBuffer()
		producer := makeProducer(workGenerator, &wg, buf)
		consumers := make([]func(), ncs)
		for i := range consumers {
			consumers[i] = makeConsumer(&wg, buf)
		}

		go producer()
		for _, consumer := range consumers {
			go consumer()
		}

		wg.Wait()

		reportResults(ncs)
		fmt.Println("Done!")
	}
}
