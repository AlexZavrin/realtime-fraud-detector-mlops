-- Витрина результатов скоринга (создаётся автоматически при первом старте
-- контейнера postgres — файл смонтирован в /docker-entrypoint-initdb.d/).
--
-- Обязательные поля витрины из ТЗ: transaction_id, score, fraud_flag.
-- Остальные поля — контекст транзакции, чтобы таблица фрод-транзакций в UI
-- была читаемой (и на будущее — для аналитики в Grafana).

CREATE TABLE IF NOT EXISTS scores (
    id               BIGSERIAL PRIMARY KEY,
    transaction_id   TEXT             NOT NULL,
    score            DOUBLE PRECISION NOT NULL,
    fraud_flag       SMALLINT         NOT NULL,
    amount           DOUBLE PRECISION,
    us_state         TEXT,
    merch            TEXT,
    cat_id           TEXT,
    transaction_time TIMESTAMP,
    created_at       TIMESTAMP        NOT NULL DEFAULT now()
);

-- Индексы под типовые запросы UI: «последние N», «последние фрод-транзакции».
CREATE INDEX IF NOT EXISTS idx_scores_id_desc     ON scores (id DESC);
CREATE INDEX IF NOT EXISTS idx_scores_fraud_flag  ON scores (fraud_flag);
CREATE INDEX IF NOT EXISTS idx_scores_created_at  ON scores (created_at DESC);
