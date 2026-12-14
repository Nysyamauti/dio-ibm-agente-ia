import json
import os
import time
from confluent_kafka import Producer

# Allow to easily change between local (host) and Docker execution
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = "payments_json"

producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})


def delivery_report(err, msg):
    if err is not None:
        print(f"❌ Erro ao entregar mensagem: {err}")
    else:
        print(
            f"✅ [JSON] Enviado para {msg.topic()} "
            f"[partição {msg.partition()} | offset {msg.offset()}]"
        )


def main():
    base_ts = int(time.time() * 1000)
    card_alvo = "CARD-123"

    # Same fraud burst and watermark push logic.
    transacoes = [
        {
            "id_transacao": "tx-fraude-001",
            "card_id": card_alvo,
            "valor": 150.00,
            "horario": base_ts,
        },
        {
            "id_transacao": "tx-fraude-002",
            "card_id": card_alvo,
            "valor": 250.00,
            "horario": base_ts + 10_000,
        },
        {
            "id_transacao": "tx-fraude-003",
            "card_id": card_alvo,
            "valor": 300.00,
            "horario": base_ts + 20_000,
        },
        {
            "id_transacao": "tx-watermark-004",
            "card_id": card_alvo,
            "valor": 10.00,
            "horario": base_ts + 35_000,
        },
    ]

    print(f"🚀 Enviando {len(transacoes)} eventos em JSON para '{TOPIC}'...")

    for tx in transacoes:
        producer.produce(
            topic=TOPIC,
            key=tx["id_transacao"].encode("utf-8"),
            value=json.dumps(tx).encode("utf-8"),
            on_delivery=delivery_report,
        )

    producer.flush()


if __name__ == "__main__":
    main()