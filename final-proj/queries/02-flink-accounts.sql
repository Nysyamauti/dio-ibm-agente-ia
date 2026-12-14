CREATE TABLE accounts (
    account_id STRING,
    card_id STRING,
    titular STRING,
    limite_credito DECIMAL(15, 2),
    atualizado_em TIMESTAMP(3),
    WATERMARK FOR atualizado_em AS atualizado_em - INTERVAL '5' SECOND,
    PRIMARY KEY (card_id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'accounts',
    'properties.bootstrap.servers' = 'kafka:29092',
    'key.format' = 'json',
    'value.format' = 'json'
);

-- You can insert sample data into the 'accounts' table using the following SQL command:
-- INSERT INTO accounts VALUES
-- ('ACC-001', 'CARD-123', 'Ana Silva', 5000.00, TIMESTAMP '2026-01-01 00:00:00'),
-- ('ACC-002', 'CARD-456', 'Bruno Souza', 12000.00, TIMESTAMP '2026-01-01 00:00:00');