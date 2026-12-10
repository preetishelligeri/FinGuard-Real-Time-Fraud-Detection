
from kafka import KafkaConsumer
import psycopg2
import json
import os
from pathlib import Path
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

consumer = KafkaConsumer(
    "transactions",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="finguard-postgres-group",
    value_deserializer=lambda value: json.loads(value.decode("utf-8"))
)

connection = psycopg2.connect(
    host=os.getenv("DB_HOST"),
    database=os.getenv("DB_NAME"),
    user=os.getenv("DB_USER"),
    password=os.getenv("DB_PASSWORD"),
    port=int(os.getenv("DB_PORT", "5432"))
)

cursor = connection.cursor()

print("FinGuard Kafka to PostgreSQL Consumer Started")

for message in consumer:
    transaction = message.value

    required_fields = [
        "transaction_id",
        "user_id",
        "amount",
        "location",
        "status"
    ]

    if not isinstance(transaction, dict) or not all(
        field in transaction for field in required_fields
    ):
        print("Invalid transaction skipped:", transaction)
        continue

    amount = transaction["amount"]
    status = transaction["status"]

    if not isinstance(amount, (int, float)) or amount < 0:
        print("Invalid amount skipped:", transaction)
        continue

    is_fraud = amount > 10000 or status == "FAILED"

    reasons = []

    if amount > 10000:
        reasons.append("High transaction amount")

    if status == "FAILED":
        reasons.append("Failed transaction")

    fraud_reason = ", ".join(reasons) if reasons else None

    try:
        cursor.execute(
            """
            INSERT INTO transactions
            (transaction_id, user_id, amount, location, status,
             is_fraud, fraud_reason)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (transaction_id) DO NOTHING
            """,
            (
                transaction["transaction_id"],
                transaction["user_id"],
                amount,
                transaction["location"],
                status,
                is_fraud,
                fraud_reason
            )
        )

        connection.commit()
        print("SAVED TO POSTGRESQL:", transaction["transaction_id"])

    except Exception as error:
        connection.rollback()
        print("DATABASE ERROR:", error)
