
from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    "transactions",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="finguard-group-2",
    value_deserializer=lambda value: json.loads(value.decode("utf-8"))
)

print("Waiting for transactions...")

for message in consumer:
    transaction = message.value

    print("Transaction received:", transaction)
    print("Partition:", message.partition)
    print("Offset:", message.offset)
    print("-" * 40)
