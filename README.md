# go-producer-consumer

A take on the Producer-Consumer problem in Go

## Usage

```bash
go run -race .  # run with data race detection
go test -race . # run tests with data race detection
```

Output is appended to `report.csv`. To run experiments from a clean slate, erase the saved results. The header can be kept for easier analysis.

```csv
producer_blocked_time,avg_wait_time,avg_turnaround_time,buffer_size,num_workers
```

## Results

TBD