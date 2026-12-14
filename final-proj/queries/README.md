[⬅️ Back to IBM Confluent](../README.md)

# SQL Queries (PostgreSQL & Apache Flink)

## ✏️ About
This folder contains the DDL and DML scripts responsible for setting up the relational sink in PostgreSQL and orchestrating the real-time stream processing jobs in Apache Flink SQL.

The pipeline performs two parallel operations on incoming payment events:
1. **Persistence (`04-flink-sink-postgres.sql`):** Writes every validated transaction into PostgreSQL via JDBC.
2. **Fraud Detection (`05-flink-fraud-detection.sql`):** Uses Flink's `MATCH_RECOGNIZE` (CEP) to detect 3 transactions within 60 seconds on the same card, enriches the alert with account data via a Temporal Join (`02-flink-accounts.sql`), and publishes the result to `desafio.fraud.detected`.

## 🗺️ Execution Order & Paths

Execute the scripts strictly in the order listed below:

| Order | Environment | Description | File | Status |
|---|---|---|---|---|
| 01 | PostgreSQL | Creates the target `transacoes_processadas` table | [01-pg-create-transactions.sql](./01-pg-create-transactions.sql) | ✅ Done |
| 02 | Flink SQL | Creates the `upsert-kafka` accounts table and seeds test cards | [02-flink-accounts.sql](./02-flink-accounts.sql) | ✅ Done |
| 03 | Flink SQL | Maps the `payments` Avro topic with a 5-second watermark | [03-flink-payments.sql](./03-flink-payments.sql) | ✅ Done |
| 04 | Flink SQL | Streams raw payments into PostgreSQL via JDBC connector | [04-flink-sink-postgres.sql](./04-flink-sink-postgres.sql) | ✅ Done |
| 05 | Flink SQL | Runs the velocity fraud rule (`MATCH_RECOGNIZE`) and temporal join | [05-flink-fraud-detection.sql](./05-flink-fraud-detection.sql) | ✅ Done |

Status legend: ⏳ Not started · 🚧 In progress · ✅ Done

## 🔧 How to run?

1. **PostgreSQL Setup (Step 01):**
   Open the PostgreSQL interactive terminal and run the contents of `01-pg-create-transactions.sql`:
   ```bash
   docker exec -it postgres psql -U postgres -d streaming_db
   ```

2. **Flink SQL Client Setup (Steps 02 to 05):**
   Open the Flink SQL CLI inside the JobManager container and execute `02-flink-accounts.sql`, `03-flink-payments.sql`, `04-flink-sink-postgres.sql`, and `05-flink-fraud-detection.sql` in sequence:
   ```bash
   docker exec -it jobmanager ./bin/sql-client.sh
   ```

> **Note:** Make sure to apply the table name fix (`processed_transactions`) in `04-flink-sink-postgres.sql` and the column order fix (`'ACC-001', 'CARD-123'`) in `02-flink-accounts.sql` before running.
