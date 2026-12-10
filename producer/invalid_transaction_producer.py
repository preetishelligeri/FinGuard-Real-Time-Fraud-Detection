
from kafka import KafkaProducer
import json

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

invalid_transaction = {
    "transaction_id": "TXN004",
    "user_id": "USER104",
    "amount": 7000,
    "status": "SUCCESS"
}

producer.send("transactions", value=invalid_transaction)
producer.flush()

print("Invalid transaction sent:", invalid_transaction)

producer.close()
