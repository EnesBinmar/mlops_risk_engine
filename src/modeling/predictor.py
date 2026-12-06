from collections.abc import Mapping
from pathlib import Path
from typing import Any, Protocol

import numpy as np
import pandas as pd


V_FEATURE_COLUMNS = tuple(f"V{index}" for index in range(1, 29))
RAW_FEATURE_COLUMNS = ("Time", *V_FEATURE_COLUMNS, "Amount")
MODEL_FEATURE_COLUMNS = (*V_FEATURE_COLUMNS, "scaled_Amount", "scaled_Time")

PROJECT_ROOT = Path(__file__).resolve().parents[2]
ARTIFACT_DIR = PROJECT_ROOT / "notebooks"


class Transformer(Protocol):
    def transform(self, values: Any) -> Any: ...


class BinaryModel(Protocol):
    input_shape: tuple[int | None, ...]

    def predict(self, values: np.ndarray, verbose: int = 0) -> Any: ...


class InvalidTransactionError(ValueError):
    pass


class FraudPredictor:
    def __init__(
        self,
        model: BinaryModel,
        amount_scaler: Transformer,
        time_scaler: Transformer,
        threshold: float,
    ) -> None:
        if model.input_shape[-1] != len(MODEL_FEATURE_COLUMNS):
            raise ValueError(
                "The model must accept "
                f"{len(MODEL_FEATURE_COLUMNS)} features; got {model.input_shape}."
            )
        self.model = model
        self.amount_scaler = amount_scaler
        self.time_scaler = time_scaler
        self.threshold = float(threshold)

    @classmethod
    def load(cls) -> "FraudPredictor":
        import joblib
        import tensorflow as tf

        model_path = ARTIFACT_DIR / "best_dnn_model.keras"
        threshold_path = ARTIFACT_DIR / "best_threshold.pkl"
        amount_scaler_path = ARTIFACT_DIR / "robust_scaler_amount.pkl"
        time_scaler_path = ARTIFACT_DIR / "robust_scaler_time.pkl"
        required_files = (
            model_path,
            threshold_path,
            amount_scaler_path,
            time_scaler_path,
        )
        missing_files = [str(path) for path in required_files if not path.is_file()]
        if missing_files:
            raise FileNotFoundError(
                "Required model artifacts are missing: " + ", ".join(missing_files)
            )

        return cls(
            model=tf.keras.models.load_model(model_path),
            amount_scaler=joblib.load(amount_scaler_path),
            time_scaler=joblib.load(time_scaler_path),
            threshold=float(joblib.load(threshold_path)),
        )

    def prepare_input(self, transaction: Mapping[str, Any]) -> np.ndarray:
        missing_columns = [
            column for column in RAW_FEATURE_COLUMNS if column not in transaction
        ]
        if missing_columns:
            raise InvalidTransactionError(
                "Transaction is missing required features: "
                + ", ".join(missing_columns)
            )

        try:
            raw_values = {
                column: float(transaction[column]) for column in RAW_FEATURE_COLUMNS
            }
        except (TypeError, ValueError) as error:
            raise InvalidTransactionError(
                "Transaction features must be numeric."
            ) from error

        raw_array = np.asarray(list(raw_values.values()), dtype=np.float64)
        if not np.isfinite(raw_array).all():
            raise InvalidTransactionError(
                "Transaction features must contain only finite values."
            )

        scaled_amount = float(
            self.amount_scaler.transform(
                pd.DataFrame([[raw_values["Amount"]]], columns=["Amount"])
            )[0][0]
        )
        scaled_time = float(
            self.time_scaler.transform(
                pd.DataFrame([[raw_values["Time"]]], columns=["Time"])
            )[0][0]
        )

        ordered_values = [
            raw_values[column] for column in V_FEATURE_COLUMNS
        ] + [scaled_amount, scaled_time]
        model_input = np.asarray([ordered_values], dtype=np.float32)
        if not np.isfinite(model_input).all():
            raise InvalidTransactionError(
                "Scaled transaction features must be finite."
            )
        return model_input

    def predict(self, transaction: Mapping[str, Any]) -> dict[str, float | int]:
        model_input = self.prepare_input(transaction)
        probabilities = np.asarray(
            self.model.predict(model_input, verbose=0)
        ).reshape(-1)
        if probabilities.size != 1 or not np.isfinite(probabilities[0]):
            raise RuntimeError("Model returned an invalid fraud probability.")

        fraud_probability = float(probabilities[0])
        return {
            "fraud_probability": fraud_probability,
            "prediction": int(fraud_probability >= self.threshold),
        }


# ---------------------------------------------------------------------------
# Dosya özeti ve kullanım sözleşmesi
# ---------------------------------------------------------------------------
# Bu modül, Kafka tüketicisi ile HTTP API'nin aynı model ön işleme ve tahmin
# mantığını kullanmasını sağlar. Böylece iki giriş yolunda özellik sırası ve
# ölçekleme farklılaşmaz.
#
# RAW_FEATURE_COLUMNS: Girdi sözleşmesindeki ham alanların sırası (Time, V1-V28,
# Amount). Class hedef etiketi bilerek bu sözleşmeye dahil edilmez.
# MODEL_FEATURE_COLUMNS: Modelin beklediği 30 sütun; V1-V28, scaled_Amount ve
# scaled_Time sırasındadır.
# PROJECT_ROOT / ARTIFACT_DIR: Model, scaler ve eşik dosyalarının proje içindeki
# konumunu belirler.
#
# Transformer ve BinaryModel, gerçek scaler/model nesnelerinin bu modülde
# kullanılan arayüzlerini tanımlar. InvalidTransactionError, geçersiz işlem
# alanları için çağırana bildirilen doğrulama hatasıdır.
#
# FraudPredictor.__init__(model, amount_scaler, time_scaler, threshold):
#   Model ve önceden eğitilmiş dönüşümleri alır; modelin 30 özellik kabul
#   ettiğini doğrular. Bir nesne döndürür.
# FraudPredictor.load():
#   notebooks/ altındaki .keras modeli, iki RobustScaler'ı ve karar eşiğini
#   yükler. Gerekli dosya yoksa FileNotFoundError üretir.
# FraudPredictor.prepare_input(transaction):
#   Time, V1-V28 ve Amount alanlarını sayısal/sonlu değerler olarak doğrular;
#   Amount ve Time'ı kendi scaler'larıyla dönüştürür; modeli beslemek üzere
#   (1, 30) boyutlu float32 NumPy dizisi döndürür.
# FraudPredictor.predict(transaction):
#   Hazırlanmış girdiyi modele verir ve {"fraud_probability": float,
#   "prediction": 0|1} sözlüğü döndürür. Sınıf, olasılığın threshold'a eşit
#   veya büyük olmasına göre belirlenir.
