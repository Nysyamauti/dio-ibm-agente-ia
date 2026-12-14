from decimal import Decimal as dec
import time
from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer

# Configuração do Schema Registry
schema_registry_conf = {'url': 'http://localhost:8081'}
schema_registry_client = SchemaRegistryClient(schema_registry_conf)

# Leitura do Schema Avro a partir de um arquivo externo
with open("schemas/payments.avsc", "r", encoding="utf-8") as f:
    schema_str = f.read()

# Função auxiliar para converter Decimal em bytes (exigido pelo Avro logicalType: decimal)
def to_avro_decimal(val, scale=2):
    d = dec(val).quantize(dec('0.01'))
    int_val = int(d * (10 ** scale))
    byte_len = (int_val.bit_length() + 7) // 8 or 1
    return int_val.to_bytes(byte_len, byteorder='big', signed=True)

# Serializador Avro configurado
avro_serializer = AvroSerializer(
    schema_registry_client,
    schema_str,
)

# Configuração do Producer do Kafka
producer_conf = {
    'bootstrap.servers': 'localhost:9092',
    'key.serializer': lambda key, ctx: key.encode('utf-8') if key else None,
    'value.serializer': avro_serializer
}

producer = SerializingProducer(producer_conf)
topic = 'payments' # Nome do tópico associado ao subject

def delivery_report(err, msg):
    if err is not None:
        print(f"❌ Erro ao entregar mensagem: {err}")
    else:
        print(f"✅ Mensagem enviada com sucesso para o tópico {msg.topic()} [partição {msg.partition()}] no offset {msg.offset()}")

# Dados de exemplo simulando uma transação financeira
# Simulação da rajada de fraude (3 transações < 60s + 1 transação para empurrar a Watermark)
base_ts = int(time.time() * 1000)
card_alvo = "CARD-123" # Mesmo card_id cadastrado na tabela 'contas'

transacao = [
    {
        "id_transacao": "tx-fraude-001",
        "card_id": card_alvo,
        "valor": to_avro_decimal("150.00"),
        "horario": base_ts
    },
    {
        "id_transacao": "tx-fraude-002",
        "card_id": card_alvo,
        "valor": to_avro_decimal("250.00"),
        "horario": base_ts + 10_000 # +10 segundos
    },
    {
        "id_transacao": "tx-fraude-003",
        "card_id": card_alvo,
        "valor": to_avro_decimal("300.00"),
        "horario": base_ts + 20_000 # +20 segundos (atinge 3 transações em < 60s)
    },
    {
        "id_transacao": "tx-watermark-004",
        "card_id": card_alvo,
        "valor": to_avro_decimal("10.00"),
        "horario": base_ts + 35_000 # +35 segundos (+15s após a 3ª, empurra a Watermark > 5s)
    }
]

print("🚀 Enviando evento de pagamento serializado em Avro...")

# Envia a mensagem assincronamente
for tx in transacao:
    producer.produce(
        topic=topic,
        key=tx["id_transacao"],
        value=tx,
        on_delivery=delivery_report
    )

# Garante o envio de todas as mensagens pendentes no buffer
producer.flush()