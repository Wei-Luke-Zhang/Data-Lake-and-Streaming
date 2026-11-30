"""Run the CSV producer and consumer concurrently using standard libraries."""

import threading
from pathlib import Path
from queue import Queue

from producer import CSVProducer
from consumer import Consumer


def main(csv_path=None, producer_delay=1.0, consumer_delay=0.1):
    q = Queue()
    errors = Queue()
    stop_event = threading.Event()
    if csv_path is None:
        csv_path = Path(__file__).with_name("transactions.csv")
    producer = CSVProducer(csv_path, q, delay=producer_delay, stop_event=stop_event)
    consumer = Consumer(q, delay=consumer_delay)

    def run(component):
        try:
            component.start()
        except Exception as exc:
            errors.put(exc)
            stop_event.set()

    producer_thread = threading.Thread(target=run, args=(producer,), name="producer")
    consumer_thread = threading.Thread(target=run, args=(consumer,), name="consumer")
    consumer_thread.start()
    producer_thread.start()
    producer_thread.join()
    consumer_thread.join()
    if not errors.empty():
        raise errors.get()
    print(f"Completed: {consumer.count} transactions, total={consumer.total:.2f}")
    return consumer


if __name__ == "__main__":
    print("Starting the Python Streaming Pipeline...")
    main()
