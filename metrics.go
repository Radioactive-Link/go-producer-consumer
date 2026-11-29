package main

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"time"
)

// metrics
var start = time.Now()
var timeMutex sync.Mutex

// how long a request took from creation to processed
var totalTurnaroundTime time.Duration

// how long a request was waiting in a queue
var totalWaitTime time.Duration

// how long the producer had to block in total
var totalProducerBlockedTime time.Duration

func clearMetrics() {
	start = time.Now()
	totalTurnaroundTime, totalWaitTime, totalProducerBlockedTime = time.Duration(0), time.Duration(0), time.Duration(0)
}

func (buf *RequestBuffer) display(changeDirection bool) {
	var count int

	// safe read
	buf.mutex.mutex.Lock()
	count = buf.count
	buf.mutex.mutex.Unlock()

	// build display
	var seconds, storage, direction string

	storage = "["
	// filled
	for range count {
		storage += "#"
	}
	// empty
	for range int(bufferLen) - count {
		storage += "-"
	}
	// close
	storage += "]" // final (example): [###--]

	if changeDirection {
		direction = "+"
	} else {
		direction = "-"
	}
	if count == int(bufferLen) {
		direction += " FULL"
	}

	seconds = fmt.Sprintf("%6.2fs", time.Since(start).Seconds())

	fmt.Printf("%s, %s %s\n", seconds, storage, direction)
}

func reportResults(numConsumers int) {
	averageWaitTime := totalWaitTime / time.Duration(requestAmount)
	averageTurnaroundTime := totalTurnaroundTime / time.Duration(requestAmount)

	fmt.Printf("average wait time: %v\naverage turnaround time: %v\nproducer blocked time: %v\n",
		averageWaitTime.Round(time.Millisecond),
		averageTurnaroundTime.Round(time.Millisecond),
		totalProducerBlockedTime.Round(time.Millisecond),
	)

	err := writeReport(
		averageWaitTime,
		averageTurnaroundTime,
		totalProducerBlockedTime,
		numConsumers,
	)

	if err != nil {
		fmt.Printf("Failed to write report: %s\n", err.Error())
	}
}

func writeReport(
	averageWaitTime,
	averageTurnaroundTime,
	totalProducerBlockedTime time.Duration,
	numConsumers int,
) (err error) {
	csv, err := os.OpenFile("report.csv", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := csv.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	_, err = fmt.Fprintf(
		csv,
		"%.3f,%.3f,%.3f,%d,%d\n",
		totalProducerBlockedTime.Seconds(),
		averageWaitTime.Seconds(),
		averageTurnaroundTime.Seconds(),
		bufferLen,
		numConsumers,
	)
	return err
}
