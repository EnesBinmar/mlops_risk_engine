import unittest
from unittest.mock import patch

import pandas as pd

from src.modeling.predictor import RAW_FEATURE_COLUMNS
from src.streaming.producer import build_transaction, stream_transactions


class FakeMetadata:
    topic = "transactions"
    partition = 0
    offset = 1


class FakeFuture:
    def get(self, timeout: int) -> FakeMetadata:
        return FakeMetadata()


class InterruptingProducer:
    def __init__(self) -> None:
        self.sent = []
        self.flushed = False
        self.closed = False

    def send(self, topic: str, value: dict[str, float]) -> FakeFuture:
        if len(self.sent) == 2:
            raise KeyboardInterrupt
        self.sent.append(value)
        return FakeFuture()

    def flush(self) -> None:
        self.flushed = True

    def close(self) -> None:
        self.closed = True


class ProducerTests(unittest.TestCase):
    def test_build_transaction_sends_only_raw_model_features(self) -> None:
        row = pd.Series(
            {
                **{column: index for index, column in enumerate(RAW_FEATURE_COLUMNS)},
                "Class": 1,
            }
        )

        transaction = build_transaction(row)

        self.assertEqual(tuple(transaction), RAW_FEATURE_COLUMNS)
        self.assertNotIn("Class", transaction)
        self.assertTrue(all(isinstance(value, float) for value in transaction.values()))

    def test_build_transaction_rejects_missing_model_feature(self) -> None:
        row = pd.Series({"Time": 0.0})

        with self.assertRaisesRegex(ValueError, "V1"):
            build_transaction(row)

    def test_loop_replays_rows_until_interrupted_and_closes_producer(self) -> None:
        dataframe = pd.DataFrame(
            [
                {column: index for index, column in enumerate(RAW_FEATURE_COLUMNS)},
                {column: index + 1 for index, column in enumerate(RAW_FEATURE_COLUMNS)},
            ]
        )
        producer = InterruptingProducer()

        with (
            patch("src.streaming.producer.DATA_PATH") as data_path,
            patch("src.streaming.producer.pd.read_csv", return_value=dataframe),
            patch("src.streaming.producer.create_producer", return_value=producer),
            patch("src.streaming.producer.time.sleep"),
        ):
            data_path.is_file.return_value = True
            stream_transactions(max_rows=2, delay_seconds=0, repeat=True)

        self.assertEqual(len(producer.sent), 2)
        self.assertTrue(producer.flushed)
        self.assertTrue(producer.closed)


if __name__ == "__main__":
    unittest.main()


# ---------------------------------------------------------------------------
# Test dosyası açıklaması
# ---------------------------------------------------------------------------
# Bu test modülü producer'ın satırı doğru mesaj sözlüğüne dönüştürmesini ve
# tekrar oynatma sırasında kaynaklarını kapatmasını sınar. FakeMetadata ve
# FakeFuture Kafka send sonucunu; InterruptingProducer ise gönderim, flush ve
# close çağrılarını gerçek broker olmadan taklit eder.
# test_build_transaction_sends_only_raw_model_features, alan sırasını ve Class
# hedef etiketinin dışarıda bırakılmasını doğrular.
# test_build_transaction_rejects_missing_model_feature, gerekli bir alan
# eksikken ValueError beklendiğini doğrular.
# test_loop_replays_rows_until_interrupted_and_closes_producer, CSV okuma,
# tekrarlama ve Ctrl+C sonrasında flush/close davranışını denetler. Patch'ler
# dosya okuma, Kafka producer ve beklemeyi test içinde taklit eder.
