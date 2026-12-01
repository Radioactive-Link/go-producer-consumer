package main

import (
	"flag"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/google/uuid"
)

const bufferLen uint = 5

type ExperimentConfig struct {
	requestAmount  uint
	consumerAmount uint
	// bufferLen not included since `RequestBuffer` depends on it being a compile-time constant.
}

func makeProducer(
	gen *rand.Rand,
	wg *sync.WaitGroup,
	buf *RequestBuffer,
	m *Metrics,
	ec *ExperimentConfig,
) func() {
	min, max := 1, 5 // time range in seconds
	wg.Add(1)
	return func() {
		defer wg.Done()

		for range ec.requestAmount {
			// fmt.Println("[PRODUCER] Generating a request")
			// generate a request with a random workload
			req := Request{
				Work:    time.Duration(min+gen.IntN(max-min+1)) * time.Second,
				Created: time.Now(),
			}

			before := time.Now()
			buf.Produce(req, m)
			// block detection rule: produced had to block if it had to wait 10+ milliseconds
			if waited := time.Since(before); waited > 10*time.Millisecond {
				m.mutex.Lock()
				m.totalProducerBlockedTime += waited
				m.mutex.Unlock()
			}
			time.Sleep(20 * time.Millisecond)
		}

		// assumption: there is only one producer. Multiple producers will require a
		//   separate wait group so that the "poison" is only added after all requests
		//   have been pushed.
		// once all requests are sent, terminate workers.
		// since the buffer is FIFO, this does not leave any unprocessed requests in the queue.
		buf.Produce(
			Request{
				Poison: true,
			},
			m,
		)
	}
}

func makeConsumer(wg *sync.WaitGroup, buf *RequestBuffer, m *Metrics) func() {
	wg.Add(1)
	return func() {
		defer wg.Done()
		// id for this consumer
		id := uuid.New()

		for {
			req := buf.Consume(m)
			queueWaitTime := time.Since(req.Created)
			if req.Poison {
				propagateTermination(buf, m)
				fmt.Printf("[CONSUMER %s]: exiting, received kill signal\n", id)
				break
			}
			// fmt.Printf("[CONSUMER %s]: Processing request\n", id)
			time.Sleep(req.Work)
			// fmt.Printf("[CONSUMER %s]: Done processing request\n", id)
			turnaroundTime := time.Since(req.Created)

			// report metrics safely
			m.mutex.Lock()
			m.totalWaitTime += queueWaitTime
			m.totalTurnaroundTime += turnaroundTime
			m.mutex.Unlock()
		}
	}
}

func propagateTermination(buf *RequestBuffer, m *Metrics) {
	buf.Produce(
		Request{
			Poison: true,
		},
		m,
	)
}

func main() {
	runAsync := flag.Bool("async", false, "set to true to run experiments concurrently. Display will be incorrect. Default is false")
	flag.Parse()

	var ewg sync.WaitGroup

	consumers := []uint{1, 2, 3, 4, 5, 10, 15, 20, 25, 30, 31}
	for _, ncs := range consumers {
		experiment := func() {
			runExperiment(&ExperimentConfig{
				requestAmount:  30,
				consumerAmount: ncs,
			})
		}

		if runAsync != nil && *runAsync {
			ewg.Go(experiment)
		} else {
			experiment() // sync
		}
	}

	ewg.Wait()
}

func runExperiment(ec *ExperimentConfig) {
	fmt.Printf("\nBeginning experiment. numConsumers=%d\n", ec.consumerAmount)
	metrics := NewMetrics(&sync.Mutex{})
	workGenerator := rand.New(rand.NewPCG(4, 2))

	var wg sync.WaitGroup
	buf := InitRequestBuffer()
	producer := makeProducer(workGenerator, &wg, buf, &metrics, ec)
	consumers := make([]func(), ec.consumerAmount)
	for i := range consumers {
		consumers[i] = makeConsumer(&wg, buf, &metrics)
	}

	go producer()
	for _, consumer := range consumers {
		go consumer()
	}

	wg.Wait()
	metrics.end = time.Now()

	reportResults(&metrics, ec)
	fmt.Println("Done!")
}
