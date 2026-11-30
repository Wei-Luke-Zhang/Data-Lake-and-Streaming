# Assignment 1: Python Streaming

Source exercise: https://github.com/nourbenali/Python-Streaming-Lab

## Run

From this directory:

```bash
python3 pipeline.py
```

No extra packages are needed. The producer sends one record per second, so
the 200-row file takes about 200 seconds.
Run `python3 -B -m unittest -v` to run the tests without waiting for that delay.

## How it works

`CSVProducer` reads records with `csv.DictReader`, prints each event and places
it in a shared `Queue`. `Consumer` waits on `Queue.get()`, processes each event,
and updates its count and total. Two threads allow waiting and processing to
overlap. The queue safely transfers events between the threads in FIFO order.

At the end of the file, the producer sends `None` to tell the consumer to stop.
The main thread waits for both workers and reports the result or raises their
error. If the consumer fails, a shared `Event` wakes the producer so it stops
reading rather than waiting through the rest of the file.

The amount uses `Decimal`, not binary floating point, so the sum preserves cents.
For the supplied dataset, the result is 200 transactions and a total of 52761.57.

## Observations

The one-second delay makes streaming easy to see: the consumer updates the
total while the producer is still reading the file. A batch version would
process the dataset as a whole. Threads let the consumer work while the
producer waits; they are useful here for I/O, not CPU-heavy calculations.

This in-memory queue has no persistence. Stopping the process loses queued
events, unlike the retained Kafka log used in Assignment 2. The queue is unbounded
in this small lab; a production pipeline would also need backpressure.

## Tests

`verification.log` records the current three regression tests: complete ordered
processing and exact totals; immediate cancellation on an invalid amount; and
termination for empty or missing input. `review_verification.log` is the earlier
review that identified the cancellation problem, before the fix.
