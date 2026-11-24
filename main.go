package main

import (
	"fmt"
	"github.com/google/uuid"
	"math/rand/v2"
	"time"
)

const numConsumers uint = 3

func makeProducer(gen *rand.Rand, buf *RequestBuffer) func() {
	min, max := 1, 5 // time range in seconds
	return func() {
		// generate a request with a random workload
		req := Request{
			Id:     uuid.New(),
			WorkMs: time.Duration(min+gen.IntN(max-min+1)) * time.Second,
		}
		buf.Produce(req)
	}
}

func makeConsumer(buf *RequestBuffer) func() {
	return func() {
		buf.Consume()
	}
}

func main() {
	fmt.Println("Initializing workers")
	rng := rand.New(rand.NewPCG(4, 2))
	workGenerator := rand.New(rng)

	buf := InitRequestBuffer()
	producer := makeProducer(workGenerator, buf)
	consumers := make([]func(), numConsumers)
	for i := range consumers {
		consumers[i] = makeConsumer(buf)
	}

	go producer()
	for _, consumer := range consumers {
		go consumer()
	}

	time.Sleep(10 * time.Second)
}
