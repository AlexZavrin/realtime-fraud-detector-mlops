# Сервис скоринга фрода: Kafka -> препроцессинг -> CatBoost -> Kafka. CPU-only.
FROM python:3.11-slim

WORKDIR /app

# libgomp1 — OpenMP-рантайм, нужен CatBoost для инференса на CPU.
RUN apt-get update \
    && apt-get install -y --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/*

# Зависимости отдельным слоем (кэширование сборки).
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Код этапов + модель и артефакты препроцессинга.
COPY src/ ./src/
COPY app/ ./app/
COPY models/ ./models/

ENV PYTHONUNBUFFERED=1

CMD ["python", "-u", "app/main.py"]
