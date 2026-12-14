import os
import time
from decimal import Decimal
from pathlib import Path
from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer

# Configing environment variables (Make it easy to run in host or docker)
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
TOPIC = "payments"

# Resolve the schema path regardless of the terminal's location
BASE_DIR = Path(__file__).resolve().parent.parent
SCHEMA_PATH = BASE_DIR / "schemas" / "payments.avsc"


def to_avro_decimal(val: str, scale: int = 2) -> bytes:
    """Converte numeric string to bytes big-endian (Avro logicalType: decimal)."""
    d = Decimal(val).quantize(Decimal(f"1e-{scale}"))
    int_val = int(d * (10**scale))
    byte_len = (int_val.bit_length() + 7) // 8 or 1
    return int_val.to_bytes(byte_len, byteorder="big", signed=True)


def delivery_report(err, msg):
    if err is not None:
        print(f"❌ Error delivering message: {err}")
    else:
        print(
            f"✅ [AVRO] Sent to {msg.topic()} "
            f"[partition {msg.partition()} | offset {msg.offset()}]"
        )


def create_producer() -> SerializingProducer:
    if not SCHEMA_PATH.exists():
        raise FileNotFoundError(f"Schema not found at: {SCHEMA_PATH}")

    schema_str = SCHEMA_PATH.read_text(encoding="utf-8")
    schema_registry_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})

    avro_serializer = AvroSerializer(schema_registry_client, schema_str)

    producer_conf = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "key.serializer": lambda key, ctx: key.encode("utf-8") if key else None,
        "value.serializer": avro_serializer,
    }
    return SerializingProducer(producer_conf)


def main():
    producer = create_producer()

    # Simulação da rajada de fraude (3 transações < 60s + 1 para avançar a Watermark)
    base_ts = int(time.time() * 1000)
    card_alvo = "CARD-123"

    transacoes = [
        {
            "id_transacao": "tx-fraude-001",
            "card_id": card_alvo,
            "valor": to_avro_decimal("150.00"),
            "horario": base_ts,
        },
        {
            "id_transacao": "tx-fraude-002",
            "card_id": card_alvo,
            "valor": to_avro_decimal("250.00"),
            "horario": base_ts + 10_000,
        },
        {
            "id_transacao": "tx-fraude-003",
            "card_id": card_alvo,
            "valor": to_avro_decimal("300.00"),
            "horario": base_ts + 20_000,
        },
        {
            "id_transacao": "tx-watermark-004",
            "card_id": card_alvo,
            "valor": to_avro_decimal("10.00"),
            "horario": base_ts + 35_000,
        },
    ]

    print(f"🚀 Sending {len(transacoes)} events in Avro to '{TOPIC}'...")

    for tx in transacoes:
        try:
            producer.produce(
                topic=TOPIC,
                key=tx["id_transacao"],
                value=tx,
                on_delivery=delivery_report,
            )
        except Exception as e:
            print(f"⚠️ Error serializing/queuing {tx['id_transacao']}: {e}")

    producer.flush()


if __name__ == "__main__":
    main()
