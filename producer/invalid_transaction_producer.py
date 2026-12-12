
from kafka import KafkaProducer
import json

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

transaction = {
    "transaction_id": "TXN008",
    "user_id": "USER108",
    "amount": -500,
    "location": "Bengaluru",
    "status": "SUCCESS"
}

producer.send("transactions", value=transaction)
producer.flush()

print("Invalid transaction sent:", transaction)

producer.close()
