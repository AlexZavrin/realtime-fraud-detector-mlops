# Real-time Fraud Scoring — ML Ops ДЗ №2

Потоковый сервис скоринга мошеннических транзакций. В отличие от ДЗ №1
(батч-скоринг файла), здесь данные идут **потоком через Kafka**, скорятся
моделью **CatBoost**, результаты складываются в **Postgres** и
визуализируются в **Streamlit**-интерфейсе.

Всё поднимается одной командой `docker compose up --build` и работает
из коробки — модель, артефакты препроцессинга и демо-данные уже в репозитории.

> Соревнование-источник данных: [teta-ml-1-2025](https://www.kaggle.com/competitions/teta-ml-1-2025).
> Inference только на CPU, GPU не требуется.

---

## Архитектура

```mermaid
flowchart LR
    UI["🖥️ Streamlit UI<br/>(имитация потока)"] -->|"topic: transactions"| K{{"Kafka<br/>(KRaft)"}}
    K -->|"transactions"| SC["⚙️ scoring-service<br/>препроц + CatBoost"]
    SC -->|"topic: scores"| K
    K -->|"scores"| SK["💾 sink-service"]
    SK -->|"INSERT"| PG[("🗄️ Postgres<br/>витрина scores")]
    PG -->|"SELECT"| UI
```

**Поток данных:** Streamlit → `transactions` → scoring-service → `scores` → sink-service → Postgres → Streamlit.

### Контейнеры (все в одной сети `fraudnet`)

| Сервис | Образ / сборка | Назначение | Порт на хосте |
|--------|----------------|------------|---------------|
| `kafka` | `apache/kafka:3.7.1` | Брокер сообщений (KRaft, без Zookeeper). Топики `transactions`, `scores` | `29092` |
| `kafka-ui` | `provectuslabs/kafka-ui` | Веб-просмотр топиков и сообщений | `8080` |
| `postgres` | `postgres:16-alpine` | БД + витрина `scores` | `5432` |
| `scoring-service` | сборка `./scoring-service` | `transactions` → препроцессинг → CatBoost → `scores` | — |
| `sink-service` | сборка `./sink-service` | `scores` → запись в Postgres | — |
| `ui` | сборка `./ui` | Streamlit: поток данных + просмотр результатов | `8501` |

---

## Требования

- **Docker Desktop** (Docker Engine 20.10+, Compose v2) — запущенный.
- ~3–4 ГБ свободного места под образы.
- Только CPU.

---

## Быстрый старт

```bash
git clone https://github.com/AlexZavrin/realtime-fraud-detector-mlops.git
cd realtime-fraud-detector-mlops
docker compose up --build
```

Первая сборка занимает несколько минут (ставятся CatBoost, Streamlit и т.д.).
Дождитесь, пока в логах появятся строки готовности:

```
rfd-scoring  | ... scoring-service ... Listening topic 'transactions' -> producing to 'scores'
rfd-sink     | ... sink-service ... Subscribed to topic 'scores'
rfd-ui       | ... You can now view your Streamlit app ...
```

Затем откройте интерфейсы:

| Что | URL |
|-----|-----|
| **Streamlit UI** (основной) | http://localhost:8501 |
| Kafka UI (топики/сообщения) | http://localhost:8080 |

> Остановить: `Ctrl+C`, затем `docker compose down`.
> Полный сброс (включая данные Postgres): `docker compose down -v`.

---

## Как пользоваться

### 1. Подать поток данных
На вкладке **«📤 Поток данных»**:
1. Источник — **«Встроенный сэмпл»** (5000 строк формата `test.csv` уже в репозитории)
   или загрузите свой `test.csv`.
2. Выберите, сколько транзакций отправить и задержку между сообщениями.
3. Нажмите **«🚀 Отправить в Kafka»**.

Строки уходят в топик `transactions`, сервис скоринга их обрабатывает и
пишет скор + флаг фрода в топик `scores`, откуда sink-сервис кладёт их в Postgres.

### 2. Посмотреть результаты
На вкладке **«📊 Посмотреть результаты»** нажмите **«Посмотреть результаты»** —
интерфейс покажет из Postgres:
- **10 последних** транзакций с `fraud_flag == 1` (если такие есть);
- **гистограмму** распределения скоров последних **100** транзакций.

---

## Контракты сообщений

**Топик `transactions`** (одна транзакция, JSON) — все колонки `test.csv` плюс
присвоенный продьюсером `transaction_id`:
```json
{ "transaction_id": "tx-ab12cd34ef56", "transaction_time": "2019-09-14 02:46",
  "merch": "fraud_Stokes, Christiansen and Sipes", "cat_id": "grocery_net",
  "amount": 25.79, "us_state": "TX", "lat": 32.14, "lon": -99.18, ... }
```

**Топик `scores`** (результат скоринга, JSON) — 3 обязательных поля
(`transaction_id`, `score`, `fraud_flag`) + контекст для витрины/UI:
```json
{ "transaction_id": "tx-ab12cd34ef56", "score": 0.0123, "fraud_flag": 0,
  "amount": 25.79, "us_state": "TX", "merch": "...", "cat_id": "grocery_net",
  "transaction_time": "2019-09-14 02:46" }
```

## Витрина Postgres (`scores`)

| Колонка | Тип | |
|---------|-----|---|
| `transaction_id` | TEXT | идентификатор транзакции |
| `score` | DOUBLE | вероятность фрода (0..1) |
| `fraud_flag` | SMALLINT | 1, если `score > 0.5` |
| `amount`, `us_state`, `merch`, `cat_id`, `transaction_time` | — | контекст транзакции |
| `created_at` | TIMESTAMP | время записи |

Проверить вручную:
```bash
docker exec -it rfd-postgres psql -U fraud -d fraud -c \
  "SELECT transaction_id, score, fraud_flag FROM scores ORDER BY id DESC LIMIT 10;"
```

---

## Структура проекта

```
.
├── docker-compose.yml          # поднимает все 6 контейнеров в одной сети
├── .env.example                # справка по переменным (для запуска НЕ нужен)
├── data/
│   └── sample_test.csv         # демо-сэмпл (формат test.csv) — работает из коробки
├── postgres/
│   └── init.sql                # создание витрины scores
├── scoring-service/            # сервис скоринга (этапы — отдельными скриптами)
│   ├── app/
│   │   ├── main.py             #   оркестрация
│   │   └── kafka_io.py         #   ЧТЕНИЕ из Kafka + ВЫГРУЗКА скора/флага в Kafka
│   ├── src/
│   │   ├── preprocessing.py    #   ПРЕПРОЦЕССИНГ (логика соревнования, из ДЗ №1)
│   │   └── scorer.py           #   СКОРИНГ моделью CatBoost
│   ├── models/
│   │   ├── model.cbm           #   предобученная модель
│   │   └── preproc.joblib      #   артефакты препроцессинга
│   ├── Dockerfile
│   └── requirements.txt
├── sink-service/               # scores -> Postgres
│   ├── app/main.py
│   ├── Dockerfile
│   └── requirements.txt
└── ui/                         # Streamlit (поток + результаты)
    ├── app/streamlit_app.py
    ├── Dockerfile
    └── requirements.txt
```

---

## Модель и препроцессинг

Используется предобученный **CatBoostClassifier** (CPU). Препроцессинг
повторяет решение соревнования и разделён на fit (на обучении) и
transform (на инференсе): все статистики посчитаны на train и сохранены в
`preproc.joblib`, поэтому **в рантайме `train.csv` не нужен**.

Шаги препроцессинга (`src/preprocessing.py::run_preproc`):
- временные признаки из `transaction_time` (час/год/месяц/день/день недели);
- расстояние клиент↔мерчант по формуле гаверсинусов;
- группировка редких категорий (топ-50 + «прочее» + NaN) и mean-encoding по target;
- импутация средними и логарифмирование числовых признаков.

Итог — 25 признаков, флаг фрода = `score > 0.5` (`MODEL_THRESHOLD` в `src/scorer.py`).

Модель уже в репозитории. Переобучение (необязательно) — скриптом из ДЗ №1
(`train/train_model.py path/to/train.csv`).

---

## Troubleshooting

- **Порт занят** (8501/8080/5432/29092): остановите занявший процесс или
  поменяйте левую часть `ports:` в `docker-compose.yml`.
- **Сервисы стартуют не сразу**: scoring/sink ждут готовности Kafka и Postgres
  (есть ретраи и healthcheck'и). На первом старте это нормально.
- **«Фрод-транзакций пока нет»**: фрод редок (~0.6%). Отправьте больше строк
  (напр. весь сэмпл, 5000) — тогда модель отметит несколько как фрод.
- **Полный сброс**: `docker compose down -v && docker compose up --build`.

---

## Соответствие критериям (зачёт на «4»)

- ✅ Публичный GitHub-репозиторий с README, `requirements`, `docker-compose.yml`.
- ✅ `docker compose up` стабильно поднимает контейнеры в одной сети.
- ✅ Имитация потока через UI (Streamlit) — отправка строк `test.csv` в Kafka.
- ✅ Сервис читает транзакции из Kafka и пишет скор+флаг фрода в Kafka.
- ✅ В сервисе есть модель (CatBoost), и она реально применяется.
- ✅ Postgres в той же сети + витрина `scores` (`transaction_id`, `score`, `fraud_flag`).
- ✅ Отдельный sink-сервис читает топик `scores` и пишет в Postgres.
- ✅ В UI раздел «Посмотреть результаты»: 10 последних фрод-транзакций + гистограмма 100 скоров.

---

DISCLAIMER. Учебный проект курса ML Ops. Данные предоставлены соревнованием
[teta-ml-1-2025](https://www.kaggle.com/competitions/teta-ml-1-2025).
