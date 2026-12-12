
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.structs import OffsetAndMetadata
import psycopg2
import json
import os
import math
from pathlib import Path
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

# Kafka consumer
consumer = KafkaConsumer(
    "transactions",
    bootstrap_servers="localhost:9092",
    enable_auto_commit=False,
    auto_offset_reset="earliest",
    group_id="finguard-postgres-group",
    value_deserializer=lambda value: value
)

# Kafka DLQ producer
dlq_producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

# PostgreSQL connection
connection = psycopg2.connect(
    host=os.getenv("DB_HOST"),
    database=os.getenv("DB_NAME"),
    user=os.getenv("DB_USER"),
    password=os.getenv("DB_PASSWORD"),
    port=int(os.getenv("DB_PORT", "5432"))
)

cursor = connection.cursor()

required_fields = [
    "transaction_id",
    "user_id",
    "amount",
    "location",
    "status"
]


def commit_message_offset(message):
    partition = TopicPartition(message.topic, message.partition)

    consumer.commit({
        partition: OffsetAndMetadata(message.offset + 1, "")
    })


def send_to_dlq(raw_message, reason):
    dlq_record = {
        "original_message": raw_message.decode(
            "utf-8", errors="replace"
        ),
        "error_reason": reason
    }

    dlq_producer.send(
        "transactions-dlq",
        value=dlq_record
    ).get(timeout=10)

    print("SENT TO DLQ:", reason)


print("FinGuard Consumer Started")
print("Manual offset commits enabled")
print("Exact per-message offset commits enabled")
print("DLQ handling enabled")

try:
    for message in consumer:
        raw_message = message.value

        try:
            transaction = json.loads(raw_message.decode("utf-8"))

            if not isinstance(transaction, dict):
                send_to_dlq(raw_message, "Transaction must be a JSON object")
                commit_message_offset(message)
                continue

            if not all(field in transaction for field in required_fields):
                send_to_dlq(raw_message, "Missing required fields")
                commit_message_offset(message)
                continue

            transaction_id = transaction["transaction_id"]
            user_id = transaction["user_id"]
            amount = transaction["amount"]
            location = transaction["location"]
            status = transaction["status"]

            if not all(
                isinstance(value, str) and value.strip()
                for value in [transaction_id, user_id, location, status]
            ):
                send_to_dlq(raw_message, "Invalid text fields")
                commit_message_offset(message)
                continue

            if (
                isinstance(amount, bool)
                or not isinstance(amount, (int, float))
                or not math.isfinite(amount)
                or amount < 0
            ):
                send_to_dlq(raw_message, "Invalid transaction amount")
                commit_message_offset(message)
                continue

            if status not in ["SUCCESS", "FAILED"]:
                send_to_dlq(raw_message, "Invalid transaction status")
                commit_message_offset(message)
                continue

            is_fraud = amount > 10000 or status == "FAILED"

            reasons = []

            if amount > 10000:
                reasons.append("High transaction amount")

            if status == "FAILED":
                reasons.append("Failed transaction")

            fraud_reason = ", ".join(reasons) if reasons else None

            cursor.execute(
                """
                INSERT INTO transactions
                (transaction_id, user_id, amount, location, status,
                 is_fraud, fraud_reason)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (transaction_id) DO NOTHING
                """,
                (
                    transaction_id,
                    user_id,
                    amount,
                    location,
                    status,
                    is_fraud,
                    fraud_reason
                )
            )

            connection.commit()

            # Commit only this successfully processed message
            commit_message_offset(message)

            print("SAVED TO POSTGRESQL:", transaction_id)

        except (json.JSONDecodeError, UnicodeDecodeError) as error:
            send_to_dlq(raw_message, str(error))
            commit_message_offset(message)

        except Exception as error:
            connection.rollback()
            print("PROCESSING ERROR:", error)
            print("Offset not committed. Message will be retried.")
            raise

except KeyboardInterrupt:
    print("Consumer stopped.")

finally:
    cursor.close()
    connection.close()
    consumer.close()
    dlq_producer.close()
    print("Connections closed.")
