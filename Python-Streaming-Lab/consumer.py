"""Consume transactions and maintain a running count and amount."""

import time
import math
from decimal import Decimal
from queue import Queue


class Consumer:
    def __init__(self, q, delay=0.1):
        if not math.isfinite(delay) or delay < 0:
            raise ValueError("delay must be finite and non-negative")
        self.q = q
        self.delay = delay
        self.count = 0
        self.total = Decimal("0")

    def start(self):
        while True:
            event = self.q.get()
            try:
                if event is None:
                    return
                print(f"[Consumer] Received: {event}", flush=True)
                self.process(event)
            finally:
                self.q.task_done()

    def process(self, event):
        # Decimal preserves exact cents when summing monetary values.
        amount = Decimal(event["amount"])
        if not amount.is_finite():
            raise ValueError("amount must be finite")
        time.sleep(self.delay)
        self.count += 1
        self.total += amount
        print(
            f"[Consumer] Transaction {event['transaction_id']}: "
            f"amount={amount:.2f}, count={self.count}, total={self.total:.2f}",
            flush=True,
        )


if __name__ == "__main__":
    # With no producer attached, this waits for incoming messages.
    Consumer(Queue()).start()
