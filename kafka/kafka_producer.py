import csv
import json
import time

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic


def create_topic(broker_url, topic_name):
    admin_client = KafkaAdminClient(
        bootstrap_servers=broker_url
    )

    try:
        topic = NewTopic(
            name=topic_name,
            num_partitions=1,
            replication_factor=1
        )

        admin_client.create_topics([topic])

        print(f"Topic '{topic_name}' created")

    except Exception as e:
        print(f"Topic may already exist: {e}")


def get_producer(broker_url):
    return KafkaProducer(
        bootstrap_servers=broker_url,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )


def produce_csv_to_kafka(
    broker_ip,
    broker_port,
    file_path,
    topic_name
):

    broker_url = f"{broker_ip}:{broker_port}"

    create_topic(broker_url, topic_name)

    producer = get_producer(broker_url)

    with open(file_path, mode="r") as file:

        csv_reader = csv.DictReader(file)

        for row in csv_reader:

            normalized = {
                k.replace(" ", "_"): v
                for k, v in row.items()
            }

            producer.send(topic_name, normalized)

            print("Sent:", normalized)

            time.sleep(0.1)

    producer.flush()

    print("Done sending data")


if __name__ == "__main__":

    csv_file_path = "/app/data/customer_churn_dataset-testing-master.csv"

    broker_ip = "kafka"

    broker_port = "29092"

    topic = "customer-churn-data"

    produce_csv_to_kafka(
        broker_ip,
        broker_port,
        csv_file_path,
        topic
    )