"""Read CSV transactions and emit them gradually into a shared queue."""

import csv
import math
from threading import Event
from pathlib import Path
from queue import Queue


class CSVProducer:
    def __init__(self, csv_path, q, delay=1.0, stop_event=None):
        if not math.isfinite(delay) or delay < 0:
            raise ValueError("delay must be finite and non-negative")
        self.csv_path = csv_path
        self.q = q
        self.delay = delay
        self.stop_event = stop_event if stop_event is not None else Event()

    def start(self):
        try:
            with open(self.csv_path, newline="", encoding="utf-8") as source:
                for event in csv.DictReader(source):
                    if self.stop_event.is_set():
                        break
                    print(f"[Producer] Sending: {event}", flush=True)
                    self.q.put(event)
                    if self.stop_event.wait(self.delay):
                        break
        finally:
            # None signals end-of-stream, including when reading fails.
            self.q.put(None)


if __name__ == "__main__":
    CSVProducer(Path(__file__).with_name("transactions.csv"), Queue()).start()
