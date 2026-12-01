# go-producer-consumer

A take on the Producer-Consumer problem in Go.

## Usage

```bash
go run -race .  # run experiments synchronously with data race detection
go test -race . # run tests with data race detection

go run -race . -async # run experiments concurrently with data race detection
```

> [!WARNING]
> Running with the `-async` flag will mess up the display since all buffer change output will write to the same stdout.
> Additionally, writing to the report is not implemented in a thread-safe way, but the spacing of consumer workloads works out such that no data races occur in practice.

Output is appended to `report.csv`. To run experiments from a clean slate, erase the saved results. The header can be kept for easier analysis.

```csv
producer_blocked_time,avg_wait_time,avg_turnaround_time,runtime,throughput,buffer_size,num_workers
```

## Result Screenshots

<img src="report/architecture.png" alt="Visualization of the implementation. One producer writes to a shared buffer, and a pool of consumers read from it. Buffer size and consumer amount scale, represented by `N`. `R` represents a slot in the buffer where a request is stored." width="400">

<img src="report/blocked_time_vs_num_consumers.png" alt="Producer blocked time in seconds vs. number of consumers and buffer size. The different colored lines represent buffer size. Note that spacing is not proportional between number of consumers as the graph is categorical." width="800" />

<img src="report/wait_time_vs_num_consumers.png" alt="Average queue wait time in seconds vs. number of consumers and buffer size. The different colored bars represent buffer size." width="800" />

<img src="report/throughput.png" alt="Average and expected ideal throughput in requests per second vs. number of consumers. The expected line represents what linear scaling would look like for a given number of workers, expressed as the average per-consumer throughput multiplied by the number of consumers. Note that spacing is again not proportional between number of consumers." width="800" />
