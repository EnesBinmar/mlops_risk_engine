import unittest

import numpy as np

from src.modeling.predictor import (
    MODEL_FEATURE_COLUMNS,
    RAW_FEATURE_COLUMNS,
    FraudPredictor,
)


class OffsetScaler:
    def __init__(self, offset: float) -> None:
        self.offset = offset

    def transform(self, values: list[list[float]]) -> np.ndarray:
        return np.asarray(values) + self.offset


class RecordingModel:
    input_shape = (None, 30)

    def __init__(self, probability: float = 0.8) -> None:
        self.probability = probability
        self.received = None

    def predict(self, values: np.ndarray, verbose: int = 0) -> np.ndarray:
        self.received = values.copy()
        return np.asarray([[self.probability]])


class FraudPredictorTests(unittest.TestCase):
    def setUp(self) -> None:
        self.model = RecordingModel()
        self.predictor = FraudPredictor(
            model=self.model,
            amount_scaler=OffsetScaler(100),
            time_scaler=OffsetScaler(200),
            threshold=0.5,
        )
        self.transaction = {
            "Time": 10,
            **{f"V{index}": index for index in range(1, 29)},
            "Amount": 20,
            "Class": 1,
        }

    def test_prepares_features_in_training_order_and_ignores_label(self) -> None:
        model_input = self.predictor.prepare_input(self.transaction)

        self.assertEqual(len(MODEL_FEATURE_COLUMNS), 30)
        self.assertEqual(
            tuple(MODEL_FEATURE_COLUMNS),
            (*RAW_FEATURE_COLUMNS[1:-1], "scaled_Amount", "scaled_Time"),
        )
        np.testing.assert_array_equal(
            model_input,
            np.asarray(
                [[*range(1, 29), 120, 210]],
                dtype=np.float32,
            ),
        )

    def test_predict_applies_threshold(self) -> None:
        result = self.predictor.predict(self.transaction)

        self.assertEqual(result, {"fraud_probability": 0.8, "prediction": 1})
        self.assertEqual(self.model.received.shape, (1, 30))

    def test_rejects_missing_required_feature(self) -> None:
        transaction = dict(self.transaction)
        del transaction["V28"]

        with self.assertRaisesRegex(ValueError, "V28"):
            self.predictor.prepare_input(transaction)

    def test_rejects_non_finite_feature(self) -> None:
        transaction = dict(self.transaction)
        transaction["Amount"] = float("nan")

        with self.assertRaisesRegex(ValueError, "finite"):
            self.predictor.prepare_input(transaction)

    def test_rejects_model_with_incompatible_feature_count(self) -> None:
        class WrongShapeModel(RecordingModel):
            input_shape = (None, 29)

        with self.assertRaisesRegex(ValueError, "30 features"):
            FraudPredictor(
                model=WrongShapeModel(),
                amount_scaler=OffsetScaler(0),
                time_scaler=OffsetScaler(0),
                threshold=0.5,
            )


if __name__ == "__main__":
    unittest.main()


# ---------------------------------------------------------------------------
# Test dosyası açıklaması
# ---------------------------------------------------------------------------
# Bu test modülü FraudPredictor'ın eğitim sözleşmesine uygun girdiyi hazırladığını
# ve tahmin sonucunu ürettiğini denetler. OffsetScaler, gerçek scaler yerine
# belirli bir sabit ekleyerek dönüşüm sırasını görünür kılar; RecordingModel
# modele verilen diziyi kaydedip kontrollü olasılık döndürür.
# FraudPredictorTests.setUp() 30 girdili test predictor'ı ve örnek işlem kurar.
# Testler özellik sırasını ve (1, 30) şeklini, Amount/Time ölçeklemesini,
# Class alanının yok sayılmasını, threshold ile 0/1 sınıf üretimini, eksik veya
# sonlu olmayan değerlerin reddini ve 30'dan farklı model girdi boyutunun
# reddini kapsar. Doğrudan çalıştırma unittest.main() üzerinden yapılır.
