
from kafka import KafkaConsumer, KafkaProducer
import json

consumer = KafkaConsumer(
    "transactions",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="finguard-dlq-processor",
    value_deserializer=lambda value: json.loads(value.decode("utf-8"))
)

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

print("FinGuard DLQ Processor Started")

for message in consumer:
    transaction = message.value

    required_fields = [
        "transaction_id",
        "user_id",
        "amount",
        "location",
        "status"
    ]

    missing_fields = [
        field for field in required_fields
        if field not in transaction
    ]

    if missing_fields:
        dlq_message = {
            "original_message": transaction,
            "error": "Missing fields: " + ", ".join(missing_fields)
        }

        producer.send("transactions-dlq", value=dlq_message)
        producer.flush()

        print("SENT TO DLQ:", dlq_message)
        continue

    if not isinstance(transaction["amount"], (int, float)) or transaction["amount"] < 0:
        dlq_message = {
            "original_message": transaction,
            "error": "Invalid transaction amount"
        }

        producer.send("transactions-dlq", value=dlq_message)
        producer.flush()

        print("SENT TO DLQ:", dlq_message)
        continue

    if transaction["amount"] > 10000 or transaction["status"] == "FAILED":
        print("FRAUD ALERT:", transaction)
    else:
        print("NORMAL TRANSACTION:", transaction)
