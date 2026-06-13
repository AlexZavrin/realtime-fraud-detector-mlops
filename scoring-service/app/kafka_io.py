"""
Слой ввода-вывода Kafka для сервиса скоринга.

Реализует этап ML-проекта «чтение сообщений из топика Kafka и выгрузка
скора модели и флага фрода в топик Kafka» — вся работа с брокером собрана
здесь отдельным скриптом:

  - wait_for_broker  : дождаться готовности брокера (ретраи на старте контейнера);
  - ensure_topics    : идемпотентно создать топики transactions / scores;
  - make_consumer    : consumer топика входных транзакций;
  - make_producer    : producer топика со скорами.

Формат сообщений — JSON (UTF-8).
"""

import json
import logging
import time

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import NoBrokersAvailable, TopicAlreadyExistsError

logger = logging.getLogger(__name__)


def _json_serializer(value: dict) -> bytes:
    return json.dumps(value, ensure_ascii=False).encode("utf-8")


def _json_deserializer(raw: bytes) -> dict:
    return json.loads(raw.decode("utf-8"))


def _key_serializer(key):
    return key.encode("utf-8") if key is not None else None


def _key_deserializer(raw):
    return raw.decode("utf-8") if raw is not None else None


def wait_for_broker(bootstrap_servers: str, retries: int = 40, delay: int = 3):
    """Блокируется, пока Kafka не станет доступной (или не кончатся попытки)."""
    for attempt in range(1, retries + 1):
        try:
            admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers)
            admin.close()
            logger.info("Kafka broker is available at %s", bootstrap_servers)
            return
        except NoBrokersAvailable:
            logger.warning(
                "Kafka not ready (%d/%d) at %s — retry in %ds",
                attempt, retries, bootstrap_servers, delay,
            )
            time.sleep(delay)
    raise RuntimeError(f"Kafka broker unavailable at {bootstrap_servers}")


def ensure_topics(bootstrap_servers: str, topics, partitions: int = 1,
                  replication: int = 1):
    """Создаёт топики, если их ещё нет (идемпотентно)."""
    admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers)
    try:
        for name in topics:
            try:
                admin.create_topics(
                    [NewTopic(name, num_partitions=partitions,
                              replication_factor=replication)]
                )
                logger.info("Created topic '%s'", name)
            except TopicAlreadyExistsError:
                logger.info("Topic '%s' already exists", name)
    finally:
        admin.close()


def make_consumer(bootstrap_servers: str, topic: str, group_id: str) -> KafkaConsumer:
    """Consumer входного топика транзакций (earliest, авто-commit)."""
    return KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=_json_deserializer,
        key_deserializer=_key_deserializer,
        consumer_timeout_ms=-1,  # бесконечное ожидание новых сообщений
    )


def make_producer(bootstrap_servers: str) -> KafkaProducer:
    """Producer выходного топика со скорами (надёжная доставка)."""
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=_json_serializer,
        key_serializer=_key_serializer,
        acks="all",
        retries=5,
        linger_ms=50,
    )
