"""
Streamlit-интерфейс real-time сервиса скоринга фрода (ДЗ №2).

Две вкладки:
  1. «Поток данных» — имитация потока поставки данных: читает строки в формате
     test.csv и построчно отправляет их в Kafka topic `transactions`
     (источник для сервиса скоринга).
  2. «Посмотреть результаты» — по кнопке показывает из Postgres:
       - 10 последних транзакций с fraud_flag == 1 (если такие есть);
       - гистограмму распределения скоров последних 100 транзакций
         (или скольких есть, если в базе меньше 100).
"""

import json
import os
import time
import uuid

import matplotlib.pyplot as plt
import pandas as pd
import psycopg2
import streamlit as st
from kafka import KafkaProducer

# --- Конфигурация из окружения ----------------------------------------------
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TRANSACTIONS_TOPIC = os.getenv("KAFKA_TRANSACTIONS_TOPIC", "transactions")
DATA_PATH = os.getenv("DATA_PATH", "/app/data/sample_test.csv")

PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
PG_DB = os.getenv("POSTGRES_DB", "fraud")
PG_USER = os.getenv("POSTGRES_USER", "fraud")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "fraud")


# --- Вспомогательные функции -------------------------------------------------
@st.cache_resource
def get_producer() -> KafkaProducer:
    """Kafka producer (создаётся один раз на сессию)."""
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
        retries=5,
        linger_ms=50,
    )


@st.cache_data
def load_source_csv(path: str) -> pd.DataFrame:
    """Читает встроенный сэмпл данных (формат test.csv)."""
    return pd.read_csv(path, encoding="utf-8-sig")


def query_df(sql: str, params=None) -> pd.DataFrame:
    """Выполняет SQL и возвращает DataFrame (без зависимости от SQLAlchemy)."""
    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB,
        user=PG_USER, password=PG_PASSWORD,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params or ())
            cols = [d[0] for d in cur.description]
            rows = cur.fetchall()
        return pd.DataFrame(rows, columns=cols)
    finally:
        conn.close()


def stream_to_kafka(df: pd.DataFrame, n_rows: int, delay_ms: int):
    """Отправляет первые n_rows строк df в топик transactions."""
    producer = get_producer()
    # to_json корректно превращает NaN -> null и numpy-типы -> родные JSON-типы.
    records = json.loads(df.head(n_rows).to_json(orient="records"))

    progress = st.progress(0.0, text="Отправка...")
    sent = 0
    total = len(records)
    for i, rec in enumerate(records):
        rec["transaction_id"] = "tx-" + uuid.uuid4().hex[:12]
        producer.send(TRANSACTIONS_TOPIC, key=rec["transaction_id"], value=rec)
        sent += 1
        if delay_ms:
            time.sleep(delay_ms / 1000.0)
        if i % 25 == 0 or i == total - 1:
            progress.progress((i + 1) / total, text=f"Отправлено {i + 1}/{total}")
    producer.flush()
    progress.empty()
    return sent


# --- Интерфейс ---------------------------------------------------------------
st.set_page_config(page_title="Real-time Fraud Scoring", page_icon="🛡️", layout="wide")
st.title("🛡️ Real-time скоринг фродовых транзакций")
st.caption("Kafka → препроцессинг → CatBoost → Kafka → Postgres")

tab_stream, tab_results = st.tabs(["📤 Поток данных", "📊 Посмотреть результаты"])

# === Вкладка 1: имитация потока =============================================
with tab_stream:
    st.subheader("Имитация потока транзакций в Kafka")
    st.write(
        f"Строки отправляются в топик **`{TRANSACTIONS_TOPIC}`**, "
        "откуда их забирает сервис скоринга."
    )

    source = st.radio(
        "Источник данных",
        ["Встроенный сэмпл", "Загрузить свой CSV (формат test.csv)"],
        horizontal=True,
    )

    df = None
    if source.startswith("Загрузить"):
        uploaded = st.file_uploader("Файл test.csv", type=["csv"])
        if uploaded is not None:
            df = pd.read_csv(uploaded, encoding="utf-8-sig")
    else:
        try:
            df = load_source_csv(DATA_PATH)
        except Exception as exc:
            st.error(f"Не удалось прочитать встроенный сэмпл {DATA_PATH}: {exc}")

    if df is not None:
        st.caption(f"Доступно строк: **{len(df)}**. Превью:")
        st.dataframe(df.head(5), use_container_width=True)

        max_n = int(len(df))
        col1, col2 = st.columns(2)
        with col1:
            n_rows = st.slider(
                "Сколько транзакций отправить",
                min_value=1, max_value=max_n,
                value=min(1000, max_n),
            )
        with col2:
            delay_ms = st.slider(
                "Задержка между сообщениями, мс (имитация реального времени)",
                min_value=0, max_value=100, value=5,
            )

        if st.button("🚀 Отправить в Kafka", type="primary"):
            try:
                sent = stream_to_kafka(df, n_rows, delay_ms)
                st.success(
                    f"Отправлено {sent} транзакций в топик '{TRANSACTIONS_TOPIC}'. "
                    "Результаты появятся во вкладке «Посмотреть результаты»."
                )
            except Exception as exc:
                st.error(f"Ошибка отправки в Kafka ({BOOTSTRAP}): {exc}")

# === Вкладка 2: результаты из Postgres ======================================
with tab_results:
    st.subheader("Результаты скоринга из Postgres")
    st.write("Данные из витрины `scores`, наполняемой sink-сервисом.")

    if st.button("📊 Посмотреть результаты", type="primary"):
        try:
            totals = query_df(
                "SELECT count(*) AS total, "
                "COALESCE(SUM(fraud_flag), 0) AS frauds FROM scores"
            )
            fraud10 = query_df(
                "SELECT transaction_id, score, fraud_flag, amount, us_state, "
                "merch, cat_id, transaction_time, created_at "
                "FROM scores WHERE fraud_flag = 1 ORDER BY id DESC LIMIT 10"
            )
            last100 = query_df(
                "SELECT score FROM scores ORDER BY id DESC LIMIT 100"
            )
        except Exception as exc:
            st.error(f"Не удалось получить данные из Postgres ({PG_HOST}:{PG_PORT}): {exc}")
        else:
            total = int(totals["total"].iloc[0])
            frauds = int(totals["frauds"].iloc[0])
            c1, c2, c3 = st.columns(3)
            c1.metric("Всего записей в витрине", total)
            c2.metric("Отмечено как фрод", frauds)
            c3.metric("Доля фрода", f"{(frauds / total * 100):.2f}%" if total else "—")

            st.markdown("#### 🚩 10 последних транзакций с `fraud_flag == 1`")
            if len(fraud10) > 0:
                st.dataframe(fraud10, use_container_width=True)
            else:
                st.info("Фрод-транзакций в базе пока нет.")

            st.markdown(f"#### 📈 Гистограмма скоров последних {len(last100)} транзакций")
            if len(last100) > 0:
                fig, ax = plt.subplots(figsize=(9, 4))
                ax.hist(
                    last100["score"].astype(float),
                    bins=30, range=(0, 1),
                    color="#4C78A8", edgecolor="white",
                )
                ax.set_xlabel("score (вероятность фрода)")
                ax.set_ylabel("Число транзакций")
                ax.set_xlim(0, 1)
                ax.set_title("Распределение скоров")
                st.pyplot(fig)
            else:
                st.info("В витрине пока нет записей. Отправьте данные на вкладке «Поток данных».")
