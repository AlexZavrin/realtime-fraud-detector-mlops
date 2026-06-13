"""
Сервис скоринга фродовых транзакций (потоковый, ДЗ №2).

Поток данных:
    Kafka topic `transactions`  ->  препроцессинг  ->  CatBoost  ->  Kafka topic `scores`

Этапы ML-проекта реализованы отдельными модулями (как требует ТЗ):
    app/kafka_io.py          — чтение из Kafka и выгрузка скора/флага в Kafka;
    src/preprocessing.py     — препроцессинг (run_preproc, логика соревнования);
    src/scorer.py            — скоринг моделью CatBoost.

Только inference, только CPU. Модель и артефакты препроцессинга лежат в
образе (models/), поэтому train.csv в рантайме не нужен.
"""

import logging
import os
import sys

import joblib
import pandas as pd

# --- Пути к модулям этапов ---------------------------------------------------
_HERE = os.path.dirname(os.path.abspath(__file__))           # /app/app
sys.path.append(os.path.abspath(os.path.join(_HERE, "..", "src")))  # /app/src

from preprocessing import run_preproc          # noqa: E402  (этап: препроцессинг)
from scorer import (                            # noqa: E402  (этап: скоринг)
    load_model,
    predict_scores,
    MODEL_THRESHOLD,
)
from kafka_io import (                          # noqa: E402  (этап: I/O Kafka)
    wait_for_broker,
    ensure_topics,
    make_consumer,
    make_producer,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger("scoring-service")

# --- Конфигурация из окружения ----------------------------------------------
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
IN_TOPIC = os.getenv("KAFKA_TRANSACTIONS_TOPIC", "transactions")
OUT_TOPIC = os.getenv("KAFKA_SCORES_TOPIC", "scores")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "scoring-service")
MODEL_PATH = os.getenv("MODEL_PATH", "/app/models/model.cbm")
ARTIFACTS_PATH = os.getenv("ARTIFACTS_PATH", "/app/models/preproc.joblib")

# Контекстные поля, которые прокидываем из входной транзакции в сообщение
# со скором — чтобы витрина/UI могли показать читаемую информацию.
CONTEXT_FIELDS = ["amount", "us_state", "merch", "cat_id", "transaction_time"]


def score_transaction(model, artifacts, tx: dict):
    """
    Скорит одну транзакцию (dict из топика transactions).
    Возвращает (transaction_id, сообщение_для_топика_scores).
    """
    tx_id = tx.get("transaction_id")

    # 1. Препроцессинг: оборачиваем одно сообщение в DataFrame на 1 строку
    features = {k: v for k, v in tx.items() if k != "transaction_id"}
    df = pd.DataFrame([features])
    X = run_preproc(df, artifacts)

    # 2. Скоринг моделью
    score = float(predict_scores(model, X)[0])
    fraud_flag = int(score > MODEL_THRESHOLD)

    # 3. Сообщение со скором (3 обязательных поля + контекст для витрины/UI)
    message = {
        "transaction_id": tx_id,
        "score": round(score, 6),
        "fraud_flag": fraud_flag,
    }
    for field in CONTEXT_FIELDS:
        if field in tx:
            message[field] = tx[field]
    return tx_id, message


def main():
    logger.info("Starting scoring service (CPU-only inference)")

    # Загрузка модели и артефактов препроцессинга (один раз на старте).
    model = load_model(MODEL_PATH)
    artifacts = joblib.load(ARTIFACTS_PATH)
    logger.info("Preproc artifacts loaded: %d features", len(artifacts["feature_order"]))

    # Готовность брокера и топиков.
    wait_for_broker(BOOTSTRAP)
    ensure_topics(BOOTSTRAP, [IN_TOPIC, OUT_TOPIC])

    consumer = make_consumer(BOOTSTRAP, IN_TOPIC, GROUP_ID)
    producer = make_producer(BOOTSTRAP)
    logger.info("Listening topic '%s' -> producing to '%s'", IN_TOPIC, OUT_TOPIC)

    processed = 0
    for record in consumer:
        tx = record.value
        try:
            tx_id, message = score_transaction(model, artifacts, tx)
            producer.send(OUT_TOPIC, key=tx_id, value=message)
            processed += 1
            if processed % 100 == 0:
                producer.flush()
                logger.info("Processed %d transactions (last score=%.4f, flag=%d)",
                            processed, message["score"], message["fraud_flag"])
        except Exception as exc:  # один битый месседж не должен ронять сервис
            logger.error("Failed to score message %s: %s",
                         tx.get("transaction_id"), exc, exc_info=True)


if __name__ == "__main__":
    main()
