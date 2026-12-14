-- Command for entering the PostgreSQL environment:
-- docker exec -it postgres psql -U postgres -d streaming_db

CREATE TABLE IF NOT EXISTS processed_transactions (
    id_transacao VARCHAR(255) PRIMARY KEY,
    card_id VARCHAR(50),
    valor NUMERIC(15, 2),
    horario TIMESTAMP
);