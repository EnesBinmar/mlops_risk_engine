import argparse
import json
import time
from pathlib import Path
from typing import Any

import pandas as pd
from kafka import KafkaProducer
from kafka.errors import KafkaError
from kafka.serializer import Serializer

from src.modeling.predictor import RAW_FEATURE_COLUMNS


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_PATH = PROJECT_ROOT / "data" / "creditcard.csv"
TOPIC = "transactions"
STREAM_DELAY_SECONDS = 1


class JsonSerializer(Serializer):
    def serialize(
        self, topic: str, headers: list[tuple[str, bytes]], data: Any
    ) -> bytes:
        return json.dumps(data).encode("utf-8")


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=["localhost:9092"],
        value_serializer=JsonSerializer(),
        acks="all",
        retries=5,
        retry_backoff_ms=1000,
    )


def build_transaction(row: pd.Series) -> dict[str, float]:
    missing_columns = [column for column in RAW_FEATURE_COLUMNS if column not in row]
    if missing_columns:
        raise ValueError(
            "Dataset is missing required model features: "
            + ", ".join(missing_columns)
        )
    return {column: float(row[column]) for column in RAW_FEATURE_COLUMNS}


def stream_transactions(
    max_rows: int | None = None,
    delay_seconds: float = STREAM_DELAY_SECONDS,
    repeat: bool = False,
) -> None:
    if max_rows is not None and max_rows <= 0:
        raise ValueError("max_rows must be greater than zero.")
    if delay_seconds < 0:
        raise ValueError("delay_seconds cannot be negative.")
    if not DATA_PATH.is_file():
        raise FileNotFoundError(f"Dataset not found: {DATA_PATH}")

    dataframe = pd.read_csv(DATA_PATH, nrows=max_rows)
    print(f"Dataset loaded. Rows: {len(dataframe)}")

    producer = create_producer()
    try:
        while True:
            for index, row in dataframe.iterrows():
                transaction = build_transaction(row)
                try:
                    metadata = producer.send(TOPIC, value=transaction).get(timeout=10)
                except KafkaError as error:
                    print(f"[KAFKA ERROR] Row {index} could not be sent: {error}")
                    continue

                print(
                    f"[SENT] Row {index} | Topic: {metadata.topic} | "
                    f"Partition: {metadata.partition} | Offset: {metadata.offset}",
                    flush=True,
                )
                time.sleep(delay_seconds)

            if not repeat:
                break
            print("Replay cycle complete; restarting from the first row.", flush=True)
    except KeyboardInterrupt:
        print("\nProducer stopped by user.")
    finally:
        try:
            producer.flush()
        finally:
            producer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Publish CSV transactions to Kafka.")
    parser.add_argument(
        "--max-rows",
        type=int,
        help="Limit the number of CSV rows to publish (useful for smoke tests).",
    )
    parser.add_argument(
        "--delay-seconds",
        type=float,
        default=STREAM_DELAY_SECONDS,
        help=f"Delay between messages; defaults to {STREAM_DELAY_SECONDS} second.",
    )
    parser.add_argument(
        "--loop",
        action="store_true",
        help="Replay the selected CSV rows continuously until interrupted.",
    )
    arguments = parser.parse_args()
    stream_transactions(
        max_rows=arguments.max_rows,
        delay_seconds=arguments.delay_seconds,
        repeat=arguments.loop,
    )


# ---------------------------------------------------------------------------
# Dosya özeti ve çalıştırma parametreleri
# ---------------------------------------------------------------------------
# Bu modül data/creditcard.csv dosyasını satır sırasını koruyarak okur ve
# transactions Kafka konusuna işlem mesajları yollar. Class etiketi gönderilmez.
# PROJECT_ROOT ve DATA_PATH, çalışma dizininden bağımsız proje/veri yolu sağlar.
# TOPIC konu adıdır; STREAM_DELAY_SECONDS varsayılan mesaj aralığıdır.
#
# JsonSerializer.serialize(topic, headers, data), Kafka istemcisinin verdiği
# mesajı UTF-8 JSON baytlarına dönüştürür; topic ve headers arayüz gereği alınır.
# create_producer() localhost:9092 broker'ına onaylı ve yeniden denemeli bir
# KafkaProducer kurar ve nesnesini döndürür.
# build_transaction(row), pandas satırında Time, V1-V28 ve Amount alanlarını
# kontrol eder, float değerlere çevirerek sözlük döndürür; eksik alan ValueError
# üretir.
# stream_transactions(max_rows=None, delay_seconds=1, repeat=False):
#   max_rows CSV'den alınacak satır sayısını sınırlar (None: tamamı);
#   delay_seconds mesajlar arasındaki beklemedir (0: bekleme yok);
#   repeat=True seçili satırları dosya başından sürekli yeniden oynatır.
#   Fonksiyon bir değer döndürmez; mesajları gönderir, gönderim metadata'sını
#   terminale yazar ve çıkarken producer'ı flush edip kapatır. Ctrl+C durdurur.
# Komut satırı seçenekleri: --max-rows, --delay-seconds ve sürekli tekrar için
# --loop. Hiçbir seçenek verilmezse dosyanın tamamı bir kez, varsayılan aralıkla
# gönderilir.
