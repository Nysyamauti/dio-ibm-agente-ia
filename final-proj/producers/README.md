[⬅️ Back to IBM Confluent](../README.md)

# Payment Producers

## ✏️ About
This folder contains Python producers responsible for simulating real-time financial transactions and publishing them to Apache Kafka topics. 

Both scripts simulate a **fraud burst scenario** for card `CARD-123` (3 rapid transactions within 60 seconds) followed by a 4th transaction (`+35s`) designed to advance the **Apache Flink watermark** and trigger the time-window aggregation.

* **Avro Producer:** Enforces strict schema validation via Schema Registry using `../schemas/payments.avsc` and handles `DECIMAL` to big-endian `bytes` conversion.
* **JSON Producer:** Publishes plain-text JSON events for quick testing and easy payload inspection in Kafka UI.

## 🗺️ Producers paths

| # | Producers | Description | File | Status |
|---|---|---|---|---|
| 01 | File `.AVRO` Producer | Serializes payment events in Avro format via Schema Registry | [producer_avro.py](./producer_avro.py) | 🚧 In progress |
| 02 | File `.JSON` Producer | Publishes plain-text JSON payment events for easy inspection | [producer_json.py](./producer_json.py) | 🚧 In progress |

Status legend: ⏳ Not started · 🚧 In progress · ✅ Done

## 🔧 How to run?

1. **Start the infrastructure:** Ensure the Docker containers (Kafka, Schema Registry, Flink, and PostgreSQL) are running from the root directory:
   ```bash
   docker-compose up -d
   ```

2. **Activate your virtual environment and install dependencies:**
   ```bash
   # Windows (PowerShell)
   .\.venv\Scripts\Activate.ps1

   # Linux / macOS
   source .venv/bin/activate

   pip install -r requirements.txt
   ```

3. **Run the desired producer** (from the repository root):
   ```bash
   # Option 1: Avro Producer (Production/Contract flow)
   python producers/producer_avro.py

   # Option 2: JSON Producer (Testing/Debugging flow)
   python producers/producer_json.py
   ```

## 🔎 Environment variables
Both scripts use default `localhost` endpoints for local execution. If you run the producers from inside a Docker container, override the variables below:

| Variable | Description | Default Value | Used In |
|---|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka broker address | `localhost:9092` | Both |
| `SCHEMA_REGISTRY_URL` | Confluent Schema Registry endpoint | `http://localhost:8081` | `producer_avro.py` |
