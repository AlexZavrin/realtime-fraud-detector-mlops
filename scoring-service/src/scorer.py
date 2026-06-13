"""
Скоринг обработанной транзакции предобученной моделью CatBoost.

Облегчённая версия скорера для потокового сервиса (ДЗ №2): из исходного
модуля ДЗ №1 оставлены только функции, нужные на инференсе, — загрузка
модели и предсказание вероятности фрода. Построение сабмишена, графики
плотности и feature-importances убраны: в потоковом сервисе результат
уходит сообщением в Kafka, а визуализация живёт в UI.

Только inference, только CPU.
"""

import logging

from catboost import CatBoostClassifier

logger = logging.getLogger(__name__)

# Порог бинаризации вероятности в метку 0/1 (как в ДЗ №1).
MODEL_THRESHOLD = 0.5


def load_model(model_path: str) -> CatBoostClassifier:
    """Загружает сериализованную модель CatBoost (CPU)."""
    logger.info("Loading CatBoost model from %s", model_path)
    model = CatBoostClassifier()
    model.load_model(model_path)
    logger.info("Model loaded (features: %d)", len(model.feature_names_))
    return model


def predict_scores(model: CatBoostClassifier, X):
    """Возвращает вероятности положительного класса (скор фрода) для строк X."""
    return model.predict_proba(X)[:, 1]
