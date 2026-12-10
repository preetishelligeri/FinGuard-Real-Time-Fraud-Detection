
from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    "transactions",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="fraud-detection-failed-test",
    value_deserializer=lambda value: json.loads(value.decode("utf-8"))
)

print("FinGuard Advanced Fraud Detection Started")

for message in consumer:
    transaction = message.value

    reasons = []

    if transaction["amount"] > 10000:
        reasons.append("High transaction amount")

    if transaction["status"] == "FAILED":
        reasons.append("Failed transaction")

    if reasons:
        print("FRAUD ALERT:", transaction)
        print("Reason:", ", ".join(reasons))
    else:
        print("NORMAL TRANSACTION:", transaction)

    print("-" * 40)
