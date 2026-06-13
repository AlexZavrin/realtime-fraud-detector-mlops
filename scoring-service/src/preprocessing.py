"""
Препроцессинг данных для сервиса fraud-detection.

Логика повторяет решение из соревнования (teta-ml-1-2025):
  - временные признаки из transaction_time;
  - расстояние клиент <-> мерчант по формуле гаверсинусов;
  - группировка редких категорий + mean-encoding по target;
  - импутация и логарифмирование числовых признаков.

Ключевое отличие от лекционного шаблона: препроцессинг разделён на
fit (на обучении) и transform (на инференсе). Все статистики, посчитанные
на train (таблицы категорий, mean-encoding, средние для импутации),
сохраняются в артефакт и переиспользуются при скоринге. Благодаря этому
контейнеру НЕ нужен train.csv в рантайме — он полностью самодостаточен.
"""

import logging

import numpy as np
import pandas as pd
from geopy.distance import great_circle

logger = logging.getLogger(__name__)

# --- Описание колонок -------------------------------------------------------

# Колонки с персональными данными — выбрасываем сразу (как в соревновании).
DROP_COLS = ["name_1", "name_2", "street", "post_code"]

# Исходные категориальные признаки.
CAT_COLS = ["gender", "merch", "cat_id", "one_city", "us_state", "jobs"]

# Временные признаки, которые извлекаем из transaction_time.
TIME_COLS = ["hour", "year", "month", "day_of_month", "day_of_week"]

# Непрерывные числовые признаки (distance считается отдельно).
CONT_COLS = ["amount", "population_city", "distance"]

TARGET_COL = "target"
N_CATS = 50  # сколько самых частых категорий кодируем индивидуально


# --- Базовые преобразования -------------------------------------------------

def add_time_features(df: pd.DataFrame) -> pd.DataFrame:
    """Извлекает час/год/месяц/день/день недели из transaction_time."""
    logger.debug("Adding time features")
    df = df.copy()
    dt = pd.to_datetime(df["transaction_time"]).dt
    df["hour"] = dt.hour
    df["year"] = dt.year
    df["month"] = dt.month
    df["day_of_month"] = dt.day
    df["day_of_week"] = dt.dayofweek
    df.drop(columns="transaction_time", inplace=True)
    return df


def add_distance_features(df: pd.DataFrame) -> pd.DataFrame:
    """Считает расстояние (км) между клиентом и мерчантом (гаверсинус)."""
    logger.debug("Calculating client<->merchant distance")
    df = df.copy()
    df["distance"] = df.apply(
        lambda x: great_circle(
            (x["lat"], x["lon"]), (x["merchant_lat"], x["merchant_lon"])
        ).km,
        axis=1,
    )
    return df.drop(columns=["lat", "lon", "merchant_lat", "merchant_lon"])


def _build_cat_mapping(series: pd.Series, n_cats: int = N_CATS) -> dict:
    """
    Строит словарь {исходное_значение: метка_категории}.
    Самые частые n_cats категорий получают индивидуальные метки cat_0..cat_{n-1},
    остальные схлопываются в 'cat_{n_cats}+', пропуски -> 'cat_NAN'.
    """
    counts = series.value_counts(dropna=True)
    mapping = {}
    for rank, value in enumerate(counts.index):
        mapping[value] = f"cat_{rank}" if rank < n_cats else f"cat_{n_cats}+"
    return mapping


def _apply_cat_mapping(series: pd.Series, mapping: dict) -> pd.Series:
    """Применяет словарь категорий; неизвестные/пустые значения -> 'cat_NAN'."""
    return series.map(mapping).fillna("cat_NAN")


# --- FIT (обучение) ---------------------------------------------------------

def fit_preproc(train: pd.DataFrame):
    """
    Обучает препроцессинг на train и возвращает (X, y, artifacts).

    artifacts — словарь со всеми статистиками, нужными на инференсе:
      cat_mappings   : {col: {value: label}}
      mean_encodings : {col_cat: {label: mean_target}}
      impute_means   : {cont_col: mean}
      global_target  : средний target (фолбэк для незнакомых категорий)
      feature_order  : порядок колонок, как их ждёт модель
      cat_features   : имена категориальных колонок для CatBoost
    """
    logger.info("Fitting preprocessing on train. Shape: %s", train.shape)
    train = train.drop(columns=[c for c in DROP_COLS if c in train.columns])
    train = add_time_features(train)

    artifacts = {
        "cat_mappings": {},
        "mean_encodings": {},
        "impute_means": {},
        "global_target": float(train[TARGET_COL].mean()),
    }

    # 1. Группировка редких категорий -> *_cat
    cat_cat_cols = []
    for col in CAT_COLS:
        mapping = _build_cat_mapping(train[col])
        artifacts["cat_mappings"][col] = mapping
        new_col = col + "_cat"
        train[new_col] = _apply_cat_mapping(train[col], mapping)
        cat_cat_cols.append(new_col)
        train.drop(columns=col, inplace=True)

    # 2. Mean-encoding для *_cat и временных признаков
    enc_source_cols = cat_cat_cols + TIME_COLS
    for col in enc_source_cols:
        means = train.groupby(col)[TARGET_COL].mean()
        artifacts["mean_encodings"][col] = means.to_dict()
        train[col + "_mean_enc"] = train[col].map(means)

    # 3. Расстояние + импутация непрерывных
    train = add_distance_features(train)
    for col in CONT_COLS:
        mean_val = float(train[col].mean())
        artifacts["impute_means"][col] = mean_val
        train[col] = train[col].fillna(mean_val)
        train[col + "_log"] = np.log(train[col] + 1)

    # 4. Финальный набор признаков
    mean_enc_cols = [c + "_mean_enc" for c in enc_source_cols]
    log_cols = [c + "_log" for c in CONT_COLS]
    feature_order = cat_cat_cols + TIME_COLS + mean_enc_cols + log_cols

    artifacts["feature_order"] = feature_order
    artifacts["cat_features"] = cat_cat_cols

    X = train[feature_order].copy()
    y = train[TARGET_COL].copy()
    logger.info("Preprocessing fitted. Feature matrix shape: %s", X.shape)
    return X, y, artifacts


# --- TRANSFORM (инференс) ----------------------------------------------------

def run_preproc(input_df: pd.DataFrame, artifacts: dict) -> pd.DataFrame:
    """
    Применяет обученный препроцессинг к новым данным (test.csv).
    Использует только сохранённые статистики — train.csv не требуется.
    """
    logger.info("Running preprocessing on input. Shape: %s", input_df.shape)
    df = input_df.drop(columns=[c for c in DROP_COLS if c in input_df.columns])
    df = add_time_features(df)

    global_target = artifacts["global_target"]

    # 1. Категории -> *_cat
    cat_cat_cols = []
    for col in CAT_COLS:
        new_col = col + "_cat"
        df[new_col] = _apply_cat_mapping(df[col], artifacts["cat_mappings"][col])
        cat_cat_cols.append(new_col)
        df.drop(columns=col, inplace=True)

    # 2. Mean-encoding (незнакомая категория -> глобальное среднее)
    for col, means in artifacts["mean_encodings"].items():
        df[col + "_mean_enc"] = df[col].map(means).fillna(global_target)

    # 3. Расстояние + импутация + лог
    df = add_distance_features(df)
    for col in CONT_COLS:
        df[col] = df[col].fillna(artifacts["impute_means"][col])
        df[col + "_log"] = np.log(df[col] + 1)

    logger.info("Preprocessing done. Output shape: %s",
                df[artifacts["feature_order"]].shape)
    return df[artifacts["feature_order"]].copy()
