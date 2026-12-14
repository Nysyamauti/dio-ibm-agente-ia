-- Comando: docker exec -it jobmanager ./bin/sql-client.sh

CREATE TABLE payments (
    id_transacao STRING,
    card_id STRING,
    valor DECIMAL(15, 2),
    horario TIMESTAMP(3),
    WATERMARK FOR horario AS horario - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'payments',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-kafka-group',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'avro-confluent',
    'avro-confluent.url' = 'http://schema-registry:8081'
);