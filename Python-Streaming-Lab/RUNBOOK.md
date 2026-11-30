# Assignment 1: Python Streaming

Source exercise: https://github.com/nourbenali/Python-Streaming-Lab

## Run

From this directory:

```bash
python3 pipeline.py
```

Python's standard library is sufficient. The producer emits one record per
second, so the supplied 200-row dataset takes approximately 200 seconds.
Run `python3 -B -m unittest -v` for the short regression tests.

## How it works

`CSVProducer` reads records with `csv.DictReader`, prints each event and places
it in a shared `Queue`. `Consumer` waits on `Queue.get()`, processes each event,
and updates its count and total. Two threads allow waiting and processing to
overlap. The queue safely transfers events between the threads in FIFO order.

The producer sends `None` after the input ends. The consumer recognizes this
sentinel and returns. The main thread joins both workers before reporting the
result. A worker exception is returned to the main thread instead of being
reported as a successful run. A shared `Event` interrupts the producer's delay
when the consumer fails, preventing it from continuing through the CSV.

The amount uses `Decimal`, not binary floating point, so the sum preserves cents.
For the supplied dataset, the result is 200 transactions and a total of 52761.57.

## Observations

Streaming processes each event before the whole dataset has arrived. Batch
processing would first collect or read the dataset as a unit. The simulated
delay makes this distinction visible. Threads help overlap I/O and waiting;
this example does not claim parallel execution of CPU-heavy Python code.

This in-memory queue has no persistence. Stopping the process loses queued
events, unlike the retained Kafka log used in Assignment 2. The queue is unbounded
in this small lab; a production pipeline would also need backpressure.

## Verification

`verification.log` records the current three regression tests: complete ordered
processing and exact totals; immediate cancellation on an invalid amount; and
termination for empty or missing input. `review_verification.log` is the earlier
review that identified the cancellation problem, before the fix.
