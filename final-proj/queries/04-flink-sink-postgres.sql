CREATE TABLE pg_transactions (
    id_transacao STRING,
    card_id STRING,
    valor DECIMAL(15, 2),
    horario TIMESTAMP(3),
    PRIMARY KEY (id_transacao) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/streaming_db',
    'table-name' = 'processed_transactions',
    'username' = 'postgres',
    'password' = 'password',
    'sink.buffer-flush.max-rows' = '1',
    'sink.buffer-flush.interval' = '0s'
);

INSERT INTO pg_transactions
SELECT 
    id_transacao,
    card_id,
    valor,
    horario
FROM pagamentos;