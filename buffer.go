package main

import (
	"fmt"
	"github.com/google/uuid"
	"sync"
	"time"
)

const bufferLen uint = 5

// Represents a request for performing work. Producer generates `Request`s, Consumers process them.
type Request struct {
	Id   uuid.UUID
	Work time.Duration
}

// Counting semaphore implementation
type CountingSemaphore struct {
	mutex *sync.Mutex // locks `count` and `cond`
	cond  *sync.Cond  // the go way of stalling. Prevents busy waiting by sleeping
	count int
}

func (semaphore *CountingSemaphore) wait() {
	semaphore.mutex.Lock()
	semaphore.count--
	if semaphore.count < 0 {
		semaphore.cond.Wait()
	}
	semaphore.mutex.Unlock()
}

func (semaphore *CountingSemaphore) signal() {
	semaphore.mutex.Lock()
	semaphore.count++
	if semaphore.count <= 0 {
		semaphore.cond.Signal()
	}
	semaphore.mutex.Unlock()
}

// Circular buffer representing request for work
type RequestBuffer struct {
	// sync
	mutex *sync.Mutex
	empty *CountingSemaphore
	full  *CountingSemaphore

	// io
	head     int
	tail     int
	requests [bufferLen]Request
}

func InitRequestBuffer() *RequestBuffer {
	var bufMutex, empty, full sync.Mutex
	emptyCond, fullCond := sync.NewCond(&empty), sync.NewCond(&full)

	return &RequestBuffer{
		mutex: &bufMutex,
		empty: &CountingSemaphore{
			mutex: &empty,
			count: 5, // buffer starts empty (all slots available)
			cond:  emptyCond,
		},
		full: &CountingSemaphore{
			mutex: &full,
			count: 0,
			cond:  fullCond,
		},
		head: 0,
		tail: 0,
	}
}

func (buffer *RequestBuffer) Produce(req Request) {
	buffer.empty.wait()
	buffer.mutex.Lock()

	// produce
	buffer.requests[buffer.head] = req
	buffer.head = (buffer.head + 1) % int(bufferLen)

	buffer.mutex.Unlock()
	buffer.full.signal() // buffer may be full now
}

func (buffer *RequestBuffer) Consume() {
	buffer.full.wait()
	buffer.mutex.Lock()

	// remove item
	req := buffer.requests[buffer.tail]
	buffer.tail = (buffer.tail + 1) % int(bufferLen)

	buffer.mutex.Unlock()
	buffer.empty.signal() // buffer may be empty now

	// consume
	processRequest(req)
}

func processRequest(req Request) {
	fmt.Println("Processing request")
	time.Sleep(req.Work)
	fmt.Println("Done processing")
}
