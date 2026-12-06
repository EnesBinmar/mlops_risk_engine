import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, TextIO

from kafka import KafkaConsumer
from kafka.serializer import Deserializer
from pydantic import ValidationError

from src.api.schemas import DataModel
from src.modeling.predictor import FraudPredictor, InvalidTransactionError


TOPIC = "transactions"
PROJECT_ROOT = Path(__file__).resolve().parents[2]
PREDICTION_LOG_PATH = PROJECT_ROOT / "logs" / "predictions.jsonl"


class JsonDeserializer(Deserializer):
    def deserialize(
        self, topic: str, headers: list[tuple[str, bytes]], value: bytes
    ) -> Any:
        return json.loads(value.decode("utf-8"))


def log_event(log_file: TextIO, event: dict[str, Any]) -> None:
    line = json.dumps(event, ensure_ascii=False)
    print(line, flush=True)
    log_file.write(line + "\n")
    log_file.flush()


def consume_transactions() -> None:
    predictor = FraudPredictor.load()
    PREDICTION_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=["localhost:9092"],
        value_deserializer=JsonDeserializer(),
        group_id="fraud-detection",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )

    try:
        with PREDICTION_LOG_PATH.open("a", encoding="utf-8") as log_file:
            log_event(
                log_file,
                {
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "event": "consumer_started",
                    "topic": TOPIC,
                },
            )
            print(f"Listening for transactions on topic '{TOPIC}'...", flush=True)
            for message in consumer:
                event = {
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "topic": message.topic,
                    "partition": message.partition,
                    "offset": message.offset,
                }
                try:
                    transaction = DataModel(**message.value)
                except (TypeError, ValidationError) as error:
                    log_event(
                        log_file,
                        {
                            **event,
                            "status": "invalid",
                            "error_type": type(error).__name__,
                        },
                    )
                    consumer.commit()
                    continue

                try:
                    result = predictor.predict(transaction.model_dump())
                except InvalidTransactionError as error:
                    log_event(
                        log_file,
                        {
                            **event,
                            "status": "invalid",
                            "error": str(error),
                        },
                    )
                    consumer.commit()
                    continue

                log_event(log_file, {**event, "status": "predicted", **result})
                consumer.commit()
    except KeyboardInterrupt:
        print("\nConsumer stopped by user.")
    finally:
        consumer.close()


if __name__ == "__main__":
    consume_transactions()


# ---------------------------------------------------------------------------
# Dosya özeti ve mesaj/çıktı açıklaması
# ---------------------------------------------------------------------------
# Bu modül transactions konusunu fraud-detection consumer group'u adına dinler,
# girişleri doğrular, FraudPredictor ile sınıflandırır ve sonuçları hem terminale
# hem logs/predictions.jsonl dosyasına JSON Lines biçiminde yazar.
# PREDICTION_LOG_PATH proje köküne göre belirlenir; ham işlem özellikleri loga
# eklenmez.
#
# JsonDeserializer.deserialize(topic, headers, value), Kafka mesaj baytlarını
# UTF-8 JSON olarak çözer ve Python nesnesi döndürür.
# log_event(log_file, event), event sözlüğünü tek JSON satırına çevirir; stdout
# ve dosyaya yazar, dosyayı hemen flush eder. Dönüş değeri yoktur.
# consume_transactions() modeli yükler, topic'e bağlanır ve mesajları işler.
# Her olayda UTC zaman damgası, topic, partition ve offset bulunur. Geçersiz
# şema/özellik mesajları status=invalid ile kaydedilip commit edilir; başarılı
# mesajlar status=predicted, fraud_probability ve prediction alanlarıyla
# kaydedilip commit edilir. Fonksiyon değer döndürmez; Ctrl+C ile durdurulur.
# auto_offset_reset="earliest" yeni consumer group'un mevcut ilk mesajdan
# başlamasını, auto-commit'in kapalı olması ise her işlenen mesajın açıkça
# commit edilmesini sağlar.
