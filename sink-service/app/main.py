"""
Sink-сервис: читает топик `scores` и складывает результаты в Postgres.

Доп.сервис из ТЗ: consumer топика `scores` (обязательные поля
transaction_id, score, fraud_flag + контекст) -> INSERT в витрину `scores`
базы Postgres. Поднимается из docker-compose в той же сети.

Сообщения вычитываются пачками (poll), пишутся одним execute_values и
коммитятся в БД; смещения Kafka коммитятся только после успешной записи
в Postgres (at-least-once).
"""

import logging
import os
import time

import psycopg2
from psycopg2.extras import execute_values
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
import json

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger("sink-service")

# --- Конфигурация из окружения ----------------------------------------------
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
SCORES_TOPIC = os.getenv("KAFKA_SCORES_TOPIC", "scores")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "sink-service")

PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
PG_DB = os.getenv("POSTGRES_DB", "fraud")
PG_USER = os.getenv("POSTGRES_USER", "fraud")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "fraud")

INSERT_SQL = """
    INSERT INTO scores
        (transaction_id, score, fraud_flag, amount, us_state, merch,
         cat_id, transaction_time)
    VALUES %s
"""


def connect_postgres(retries: int = 40, delay: int = 3):
    """Подключение к Postgres с ретраями (БД может ещё подниматься)."""
    for attempt in range(1, retries + 1):
        try:
            conn = psycopg2.connect(
                host=PG_HOST, port=PG_PORT, dbname=PG_DB,
                user=PG_USER, password=PG_PASSWORD,
            )
            conn.autocommit = False
            logger.info("Connected to Postgres at %s:%s/%s", PG_HOST, PG_PORT, PG_DB)
            return conn
        except psycopg2.OperationalError as exc:
            logger.warning("Postgres not ready (%d/%d): %s — retry in %ds",
                           attempt, retries, exc, delay)
            time.sleep(delay)
    raise RuntimeError("Postgres unavailable")


def connect_consumer(retries: int = 40, delay: int = 3) -> KafkaConsumer:
    """Consumer топика scores с ретраями ожидания брокера."""
    for attempt in range(1, retries + 1):
        try:
            consumer = KafkaConsumer(
                SCORES_TOPIC,
                bootstrap_servers=BOOTSTRAP,
                group_id=GROUP_ID,
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                value_deserializer=lambda b: json.loads(b.decode("utf-8")),
            )
            logger.info("Subscribed to topic '%s' at %s", SCORES_TOPIC, BOOTSTRAP)
            return consumer
        except NoBrokersAvailable:
            logger.warning("Kafka not ready (%d/%d) — retry in %ds",
                           attempt, retries, delay)
            time.sleep(delay)
    raise RuntimeError("Kafka broker unavailable")


def _row_from_message(v: dict):
    """Готовит кортеж значений для INSERT из сообщения топика scores."""
    return (
        v.get("transaction_id"),
        v.get("score"),
        v.get("fraud_flag"),
        v.get("amount"),
        v.get("us_state"),
        v.get("merch"),
        v.get("cat_id"),
        v.get("transaction_time"),  # строку 'YYYY-MM-DD HH:MM' Postgres кастит сам
    )


def main():
    logger.info("Starting sink service (scores -> Postgres)")
    conn = connect_postgres()
    consumer = connect_consumer()

    total = 0
    try:
        while True:
            batch = consumer.poll(timeout_ms=1000, max_records=500)
            rows = [
                _row_from_message(record.value)
                for records in batch.values()
                for record in records
            ]
            if not rows:
                continue
            try:
                with conn.cursor() as cur:
                    execute_values(cur, INSERT_SQL, rows)
                conn.commit()
                consumer.commit()  # двигаем offset только после успешной записи
                total += len(rows)
                logger.info("Inserted %d rows (total=%d)", len(rows), total)
            except Exception as exc:
                conn.rollback()
                logger.error("DB write failed, will retry batch: %s", exc, exc_info=True)
                time.sleep(2)
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()
