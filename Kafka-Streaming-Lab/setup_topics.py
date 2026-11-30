"""Create only this coursework's topics; never delete existing data."""

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

TOPICS = {
    "transactions-csv": 1,
    "transactions-csv-parallel": 3,
    "transactions-json-raw": 3,
    "transactions-json-filtered": 3,
    "transactions-json-errors": 1,
}


def main():
    admin = KafkaAdminClient(bootstrap_servers="localhost:9092")
    try:
        for name, partitions in TOPICS.items():
            try:
                admin.create_topics([NewTopic(name, partitions, 1)])
                print(f"Created {name}: {partitions} partitions")
            except TopicAlreadyExistsError:
                print(f"Already exists: {name}")
    finally:
        admin.close()


if __name__ == "__main__":
    main()
