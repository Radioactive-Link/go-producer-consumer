package main

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"time"
)

type Metrics struct {
	mutex                    *sync.Mutex
	start                    time.Time
	end                      time.Time
	totalTurnaroundTime      time.Duration
	totalWaitTime            time.Duration
	totalProducerBlockedTime time.Duration

	// derived
	runtime               time.Duration
	throughput            float64
	averageTurnaroundTime time.Duration
	averageWaitTime       time.Duration
}

func NewMetrics(mu *sync.Mutex) Metrics {
	return Metrics{
		start: time.Now(),
		mutex: mu,
	}
}

func (m *Metrics) WithDerived(ec *ExperimentConfig) Metrics {
	rad := time.Duration(ec.requestAmount)
	runtime := time.Since(m.start)
	return Metrics{
		start:                    m.start,
		totalTurnaroundTime:      m.totalTurnaroundTime,
		totalWaitTime:            m.totalWaitTime,
		totalProducerBlockedTime: m.totalProducerBlockedTime,

		runtime:               runtime,
		throughput:            float64(ec.requestAmount) / runtime.Seconds(),
		averageWaitTime:       m.totalWaitTime / rad,
		averageTurnaroundTime: m.totalTurnaroundTime / rad,
	}
}

func (buf *RequestBuffer) display(changeDirection bool, metrics *Metrics) {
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

	metrics.mutex.Lock()
	seconds = fmt.Sprintf("%6.2fs", time.Since(metrics.start).Seconds())
	metrics.mutex.Unlock()

	fmt.Printf("%s, %s %s\n", seconds, storage, direction)
}

func reportResults(metrics *Metrics, ec *ExperimentConfig) {
	dm := metrics.WithDerived(ec)

	fmt.Printf("average wait time: %v\naverage turnaround time: %v\nproducer blocked time: %v\n",
		dm.averageWaitTime.Round(time.Millisecond),
		dm.averageTurnaroundTime.Round(time.Millisecond),
		dm.totalProducerBlockedTime.Round(time.Millisecond),
	)

	writeReport := func() (err error) {
		csv, err := os.OpenFile("report2.csv", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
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
			"%.3f,%.3f,%.3f,%.3f,%.3f,%d,%d\n",
			dm.totalProducerBlockedTime.Seconds(),
			dm.averageWaitTime.Seconds(),
			dm.averageTurnaroundTime.Seconds(),
			dm.runtime.Seconds(),
			dm.throughput,
			bufferLen,
			ec.consumerAmount,
		)
		return err
	}

	err := writeReport()
	if err != nil {
		fmt.Printf("Failed to write report: %s\n", err.Error())
	}
}
