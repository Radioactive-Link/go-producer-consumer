package main

import (
	"sync"
	"time"

	"github.com/google/uuid"
)

// Represents a request for performing work. Producer generates `Request`s, Consumers process them.
type Request struct {
	Id      uuid.UUID
	Work    time.Duration
	Created time.Time
	Poison  bool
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
	mutex *CountingSemaphore // counts 1 to 0, locking the requests buffer, head, tail, and count
	empty *CountingSemaphore // counts 5 to 0: how many spaces are empty
	full  *CountingSemaphore // counts 0 to 5: how many spaces are full

	// io
	head     int
	tail     int
	count    int // for display
	requests [bufferLen]Request
}

func InitRequestBuffer() *RequestBuffer {
	var bufMutex, empty, full sync.Mutex
	bufCond, emptyCond, fullCond := sync.NewCond(&bufMutex), sync.NewCond(&empty), sync.NewCond(&full)

	return &RequestBuffer{
		mutex: &CountingSemaphore{
			mutex: &bufMutex,
			count: 1,
			cond:  bufCond,
		},
		empty: &CountingSemaphore{
			mutex: &empty,
			count: int(bufferLen), // buffer starts empty (all slots available)
			cond:  emptyCond,
		},
		full: &CountingSemaphore{
			mutex: &full,
			count: 0,
			cond:  fullCond,
		},
		head:  0,
		tail:  0,
		count: 0,
	}
}

func (buffer *RequestBuffer) Produce(req Request, metrics *Metrics) {
	buffer.empty.wait()
	buffer.mutex.wait()

	// produce
	buffer.requests[buffer.head] = req
	buffer.head = (buffer.head + 1) % int(bufferLen)
	buffer.count++

	buffer.display(true, metrics)

	buffer.mutex.signal()
	buffer.full.signal() // buffer may be full now
}

func (buffer *RequestBuffer) Consume(metrics *Metrics) Request {
	buffer.full.wait()
	buffer.mutex.wait()

	// remove item
	req := buffer.requests[buffer.tail]
	buffer.tail = (buffer.tail + 1) % int(bufferLen)
	buffer.count--

	buffer.display(false, metrics)

	buffer.mutex.signal()
	buffer.empty.signal() // buffer may be empty now

	// consume
	return req
}
