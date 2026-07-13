#!/usr/bin/env python3
"""
ML-модель для фильтрации сделок.
Использование:
  python3 train_ml.py          # обучить и сохранить модель
  python3 train_ml.py --eval   # только показать метрики (без сохранения)
"""
import json
import sys
import joblib
import numpy as np
from pathlib import Path
from sklearn.ensemble import RandomForestClassifier, GradientBoostingClassifier
from sklearn.preprocessing import LabelEncoder
from sklearn.metrics import (
    classification_report, roc_auc_score, precision_score, recall_score
)
from sklearn.calibration import CalibratedClassifierCV

DATASET_PATH = Path(__file__).parent / "training_dataset.jsonl"
MODEL_PATH   = Path(__file__).parent / "signal_model.pkl"

# IMPORTANT: order must match _ml_featurize() in trading_bot_v8_3.py exactly (23 features)
FEATURE_COLS = [
    "rsi", "rsi_htf",
    "rsi_prev", "rsi_delta",          # FIX-63: RSI reversal direction
    "rvol", "atr_norm", "atr_zscore", # FIX-63: real zscore
    "macd_sign",
    "ob_imbalance", "tick_delta", "funding",
    "confidence", "above_vwap", "trend_enc", "side_enc",
    "aggression", "candle_count", "htf_candle_count",
    "hour_sin", "hour_cos", "dow_sin", "dow_cos",
    "local_regime_enc",
]

TREND_MAP = {"BEARISH": -1, "SIDEWAYS": 0, "BULLISH": 1}
SIDE_MAP  = {"LONG": 1, "SHORT": -1}
LOCAL_REGIME_MAP = {"STRONG_BEARISH": -2, "BEARISH": -1, "SIDEWAYS": 0, "CHOP": 0, "NORMAL": 0, "BULLISH": 1, "STRONG_BULLISH": 2, "STRONG_TREND": 2}


def load_records():
    with open(DATASET_PATH) as f:
        records = [json.loads(l) for l in f if l.strip()]
    # Только реальные закрытые сделки с известным outcome
    # type=executed (новые) + записи без type (старые, до schema_version 2)
    executed = [
        r for r in records
        if r.get("outcome") in ("WIN", "LOSS")
        and r.get("type", "executed") == "executed"
    ]
    skipped = len(records) - len(executed)
    if skipped > 0:
        print(f"Пропущено {skipped} записей (near/blocked) — используем только executed.")
    return executed


def featurize(records):
    rows = []
    labels = []
    for r in records:
        f = r["features"]
        atr = f.get("atr", 0)
        price_proxy = 1.0  # нет цены в датасете, нормализуем ATR через rvol
        atr_norm = atr / (f.get("rvol", 1) + 1e-9) * 0.01  # относительный ATR
        hour_utc = float(f.get("hour_utc", 0) or 0)
        dow_utc = float(f.get("dow_utc", 0) or 0)
        hour_angle = 2 * np.pi * (hour_utc / 24.0)
        dow_angle = 2 * np.pi * (dow_utc / 7.0)

        # FIX-63: rsi_prev / rsi_delta — old records default rsi_prev=rsi → delta=0
        rsi_now   = f.get("rsi", 50)
        rsi_prev  = f.get("rsi_prev", rsi_now)
        rsi_delta = rsi_now - rsi_prev
        # FIX-63: atr_zscore stored directly by build_features since this session
        atr_zscore = f.get("atr_zscore", 0.0)
        # regime: stored at top-level r["regime"] (features dict has no "trend" key)
        regime = r.get("regime", f.get("local_regime", "SIDEWAYS"))
        row = [
            rsi_now,
            f.get("rsi_htf", 50),
            rsi_prev,                                          # FIX-63
            rsi_delta,                                         # FIX-63
            min(f.get("rvol", 0), 20),                        # cap outlier TRX=16
            atr_norm,
            atr_zscore,                                        # FIX-63
            1 if f.get("macd_hist", 0) > 0 else -1,
            f.get("ob_imbalance", 1.0),
            f.get("tick_delta", 0),
            f.get("funding", 0) * 1000,                       # привести к %
            f.get("confidence", 0),
            1 if f.get("above_vwap", False) else 0,
            TREND_MAP.get(regime, 0),
            SIDE_MAP.get(r.get("side", "LONG"), 1),
            f.get("aggression", f.get("aggression_ratio", 0.5)),
            min(f.get("candle_count", 0), 500),
            min(f.get("htf_candle_count", 0), 500),
            np.sin(hour_angle),
            np.cos(hour_angle),
            np.sin(dow_angle),
            np.cos(dow_angle),
            LOCAL_REGIME_MAP.get(f.get("local_regime", regime), 0),
        ]
        rows.append(row)
        labels.append(1 if r["outcome"] == "WIN" else 0)
    return np.array(rows, dtype=float), np.array(labels)


def time_split(records, test_days=2):
    """Сортируем по ts, последние test_days дней → test."""
    records_sorted = sorted(records, key=lambda r: r["ts"])
    all_days = sorted(set(r["dt"][:10] for r in records_sorted))
    if len(all_days) <= test_days:
        raise ValueError(
            f"Недостаточно дней для split: есть {len(all_days)}, нужно хотя бы {test_days + 1}."
        )
    split_day = all_days[-test_days]
    train = [r for r in records_sorted if r["dt"][:10] < split_day]
    test  = [r for r in records_sorted if r["dt"][:10] >= split_day]
    return train, test, split_day


def main():
    eval_only = "--eval" in sys.argv
    records = load_records()
    print(f"Загружено записей: {len(records)}")

    if len(records) < 50:
        print("Слишком мало записей для обучения: нужно хотя бы 50.")
        sys.exit(1)

    try:
        train_recs, test_recs, split_day = time_split(records, test_days=2)
    except ValueError as e:
        print(str(e))
        sys.exit(1)

    if not train_recs or not test_recs:
        print("Недостаточно данных после time split.")
        sys.exit(1)

    print(f"Train: {len(train_recs)}  Test: {len(test_recs)}  (split: {split_day})")

    X_train, y_train = featurize(train_recs)
    X_test,  y_test  = featurize(test_recs)

    if len(set(y_train)) < 2 or len(set(y_test)) < 2:
        print("Недостаточно разнообразия классов WIN/LOSS для обучения или оценки.")
        sys.exit(1)

    print(f"Train WIN/LOSS: {y_train.sum()}/{(1-y_train).sum()}")
    print(f"Test  WIN/LOSS: {y_test.sum()}/{(1-y_test).sum()}")

    # --- Обучение ---
    rf = RandomForestClassifier(
        n_estimators=300,
        max_depth=6,
        min_samples_leaf=8,
        class_weight="balanced",
        random_state=42,
    )
    # Калибровка вероятностей (важно для порога predict_proba)
    model = CalibratedClassifierCV(rf, cv=3, method="isotonic")
    model.fit(X_train, y_train)

    # --- Метрики ---
    proba = model.predict_proba(X_test)[:, 1]
    pred  = (proba >= 0.55).astype(int)

    print("\n=== Метрики на тест-сете ===")
    try:
        auc = roc_auc_score(y_test, proba)
        print(f"ROC-AUC:   {auc:.3f}  (>0.6 = полезно, >0.7 = хорошо)")
    except Exception:
        print("ROC-AUC: N/A")

    print(f"Precision: {precision_score(y_test, pred, zero_division=0):.3f}")
    print(f"Recall:    {recall_score(y_test, pred, zero_division=0):.3f}")
    print(classification_report(y_test, pred, target_names=["LOSS", "WIN"], zero_division=0))

    # Симуляция: что если торговать только при proba >= 0.55
    thresholds = [0.50, 0.55, 0.60, 0.65]
    print("=== Симуляция фильтрации по порогу ===")
    print(f"{'Порог':>6} | {'Пропущено':>9} | {'WR':>6} | {'Сделок':>7}")
    for thr in thresholds:
        mask = proba >= thr
        if mask.sum() == 0:
            print(f"{thr:>6.2f} | все пропущены")
            continue
        wr = y_test[mask].mean()
        skipped = (~mask).sum()
        print(f"{thr:>6.2f} | {skipped:>9} | {wr:>6.1%} | {mask.sum():>7}")

    # --- Важность фичей ---
    base_rf = model.calibrated_classifiers_[0].estimator
    importances = base_rf.feature_importances_
    print("\n=== Важность фичей (RandomForest) ===")
    for name, imp in sorted(zip(FEATURE_COLS, importances), key=lambda x: -x[1]):
        bar = "█" * int(imp * 40)
        print(f"  {name:<15} {imp:.3f}  {bar}")

    if not eval_only:
        # Формат совместим с load_ml_model() в trading_bot_v8_3.py
        payload = {"model": model, "feature_cols": FEATURE_COLS}
        joblib.dump(payload, MODEL_PATH)
        print(f"\nМодель сохранена: {MODEL_PATH}")

        # Сохраняем метаданные (порог, фичи)
        meta = {
            "feature_cols": FEATURE_COLS,
            "threshold": 0.55,
            "train_size": len(train_recs),
            "test_auc": round(float(roc_auc_score(y_test, proba)), 4) if len(set(y_test)) > 1 else None,
        }
        import json as _json
        with open(MODEL_PATH.with_suffix(".meta.json"), "w") as f:
            _json.dump(meta, f, indent=2)
        print(f"Метаданные: {MODEL_PATH.with_suffix('.meta.json')}")


if __name__ == "__main__":
    main()
