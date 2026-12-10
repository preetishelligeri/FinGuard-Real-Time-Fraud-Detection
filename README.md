# FinGuard – Real-Time Fraud Detection System

FinGuard is a real-time transaction monitoring and fraud detection project built using Apache Kafka, Python, PostgreSQL, Docker, and Streamlit.

## Project Overview

FinGuard processes financial transactions through Kafka, applies rule-based fraud detection, stores valid transactions in PostgreSQL, and displays analytics through an interactive Streamlit dashboard.

## Architecture

Transaction Producer -> Kafka -> Fraud Detection / Validation -> PostgreSQL -> Streamlit Dashboard

Invalid transactions are routed to a Dead Letter Queue (DLQ) for inspection.

## Technologies Used

- Python
- Apache Kafka 4.1.1
- Docker and Docker Compose
- PostgreSQL 16
- Streamlit
- Pandas
- kafka-python
- psycopg2
- python-dotenv

## Features

- Real-time transaction production using Python.
- Kafka topic and partition management.
- Kafka consumer processing.
- Rule-based fraud detection.
- Detection of high-value and failed transactions.
- Dead Letter Queue for invalid transactions.
- PostgreSQL transaction storage.
- Duplicate transaction prevention using primary keys.
- Interactive fraud analytics dashboard.
- Automatic dashboard refresh.

## Fraud Detection Rules

1. Transactions above 10,000 are flagged as suspicious.
2. Transactions with FAILED status are flagged as suspicious.

These are demonstration rules and are not a production banking fraud model.

## Project Structure

    FinGuard/
    +-- consumer/
    +-- dashboard/
    +-- database/
    +-- fraud_detection/
    +-- producer/
    +-- docker-compose.yml
    +-- requirements.txt
    +-- .gitignore

## Setup Instructions

### 1. Clone the repository

    git clone https://github.com/preetishelligeri/FinGuard-Real-Time-Fraud-Detection.git

### 2. Navigate to the project

    cd FinGuard-Real-Time-Fraud-Detection

### 3. Install dependencies

    py -3.12 -m pip install -r requirements.txt

### 4. Configure environment variables

Create a local .env file in the project root:

    DB_HOST=localhost
    DB_NAME=finguard
    DB_USER=finguard
    DB_PASSWORD=your_postgres_password
    DB_PORT=5432

Never upload your actual .env file.

### 5. Start Kafka

    docker compose up -d

### 6. Create Kafka topics

Create the 	ransactions and 	ransactions-dlq topics with 3 partitions and replication factor 1.

### 7. Start the PostgreSQL database

Run a PostgreSQL 16 container with database inguard, user inguard, and the password configured in your .env file.

Create the 	ransactions table using the schema in the project documentation or source code.

### 8. Run the application

Start the producer, consumers, fraud detection processor, and dashboard in separate PowerShell terminals.

Dashboard command:

    py -3.12 -m streamlit run dashboard/app.py

Open:

    http://localhost:8501

## Future Enhancements

- PySpark Structured Streaming.
- Advanced data validation.
- Machine learning-based fraud detection.
- Improved monitoring and logging.
- Airflow-based orchestration.

## Author

Preeti Shelligeri

GitHub: https://github.com/preetishelligeri

