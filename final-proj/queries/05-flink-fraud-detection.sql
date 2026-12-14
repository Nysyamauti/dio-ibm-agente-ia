CREATE TABLE fraud_detected (
    card_id STRING,
    account_id STRING,
    titular STRING,
    qtd_transacoes BIGINT,
    valor_total DECIMAL(15, 2),
    primeira_tx STRING,
    ultima_tx STRING,
    inicio_janela TIMESTAMP(3),
    fim_janela TIMESTAMP(3),
    regra STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'desafio.fraud.detected',
    'properties.bootstrap.servers' = 'kafka:29092',
    'format' = 'json'
);

SET 'table.exec.source.idle-timeout' = '5s';
SET 'pipeline.name' = 'fraud-detection-job';

INSERT INTO fraud_detected
SELECT
    f.card_id,
    c.account_id,
    c.titular,
    f.qtd_transacoes,
    f.valor_total,
    f.primeira_tx,
    f.ultima_tx,
    f.inicio_janela,
    f.fim_janela,
    'RULE_VELOCITY' AS regra
FROM (
    SELECT *
    FROM payments
    MATCH_RECOGNIZE (
        PARTITION BY card_id
        ORDER BY horario
        MEASURES
            FIRST(T.id_transacao) AS primeira_tx,
            LAST(T.id_transacao) AS ultima_tx,
            COUNT(T.id_transacao) AS qtd_transacoes,
            SUM(T.valor) AS valor_total,
            FIRST(T.horario) AS inicio_janela,
            LAST(T.horario) AS fim_janela
        ONE ROW PER MATCH
        AFTER MATCH SKIP PAST LAST ROW
        PATTERN (T{3}) WITHIN INTERVAL '60' SECOND
        DEFINE
            T AS T.valor > 0
    )
) AS f
LEFT JOIN contas FOR SYSTEM_TIME AS OF f.fim_janela AS c
    ON f.card_id = c.card_id;