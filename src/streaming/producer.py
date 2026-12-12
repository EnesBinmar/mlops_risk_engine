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
# Dosyanin amaci, kod bolumleri ve calistirma parametreleri
# ---------------------------------------------------------------------------
# GENEL AKIS
# Bu dosya data/creditcard.csv dosyasindaki islemleri okuyup her satiri bir
# JSON mesaji olarak localhost'taki Kafka broker'ina, "transactions" konusuna
# gonderir. Mesajdaki alanlar RAW_FEATURE_COLUMNS ile sinirlidir; CSV'de varsa
# "Class" gibi hedef etiketi bu listeye dahil olmadigi icin gonderilmez.
#
# ITHALATLAR VE SABITLER
# argparse komut satiri seceneklerini tanimlar; json veriyi JSON metnine cevirir;
# time mesajlar arasinda beklemeyi saglar; Path dosya yollarini kurar.
# Any, serializer metodunun genel veri tipini belirtir. pandas CSV'yi okumak ve
# satirlarla calismak, KafkaProducer mesaj gondermek, KafkaError gonderim
# hatalarini yakalamak, Serializer ise JSON serializer arayuzunu uygulamak
# icin kullanilir. RAW_FEATURE_COLUMNS, modelin bekledigi ham alanlari ortak
# kaynaktan alir.
# PROJECT_ROOT proje kokunu, DATA_PATH CSV dosyasinin yolunu, TOPIC Kafka konu
# adini, STREAM_DELAY_SECONDS varsayilan mesaj araligini belirtir.
#
# JsonSerializer.serialize(topic, headers, data)
# Kafka istemcisi bu metodu her mesaj degerini serilestirmek icin cagirir.
# data json.dumps ile JSON metnine, ardindan UTF-8 bytes degerine donusturulur.
# topic ve headers, Kafka Serializer arayuzunun metod imzasi geregi bulunur;
# bu uygulamada serilestirme icin kullanilmazlar.
#
# create_producer()
# localhost:9092 adresindeki Kafka broker'ina baglanacak KafkaProducer'i kurar.
# value_serializer, her mesaj degerinin JsonSerializer ile kodlanmasini saglar.
# acks="all", gonderimin broker tarafinda onaylanmasini ister; retries ve
# retry_backoff_ms, gonderim basarisizliginda yeniden deneme davranisini ayarlar.
# Fonksiyon kurulan producer nesnesini dondurur.
#
# build_transaction(row)
# Pandas DataFrame'indeki tek bir satiri alir. RAW_FEATURE_COLUMNS icindeki
# zorunlu sutunlardan biri yoksa eksik sutun adlarini iceren ValueError firlatir.
# Tum gerekli degerleri float'a cevirip sutun adlarini anahtar olarak kullanan
# bir sozluk dondurur; bu sozluk Kafka'ya gonderilecek tek islem mesajidir.
#
# stream_transactions(max_rows=None, delay_seconds=1, repeat=False)
# 1. max_rows verilmis ama sifir veya negatifse, ya da delay_seconds negatifse
#    ValueError firlatir. CSV dosyasi yoksa FileNotFoundError firlatir.
# 2. pd.read_csv dosyayi okur. max_rows verildiyse yalnizca o kadar satir alir;
#    None ise dosyanin tamamini okur. Okunan satir sayisi terminale yazilir.
# 3. Kafka producer olusturulur ve satirlar sirasiyla dolasilir. Her satir
#    build_transaction ile mesaja cevrilir, producer.send ile TOPIC'e gonderilir.
#    .get(timeout=10), gonderim sonucunu ve metadata'yi en fazla 10 saniye bekler.
# 4. KafkaError olusursa hata satir numarasiyla yazilir ve sonraki satira gecilir.
#    Basarili gonderimde topic, partition ve offset bilgileri yazilir; ardindan
#    delay_seconds kadar beklenir (0 verilirse bekleme yapilmaz).
# 5. repeat=False ise bir turdan sonra dongu biter. repeat=True ise satirlar
#    dosyanin basindan yeniden gonderilir. Ctrl+C (KeyboardInterrupt) yakalanip
#    kullaniciya durdurma mesaji gosterilir.
# 6. Normal bitis, Ctrl+C veya baska bir hata durumunda finally calisir:
#    producer.flush() bekleyen mesajlari tamamlamaya calisir, producer.close()
#    producer'i kapatir. Ic ice finally kullanimi, flush hata verse bile close'un
#    cagrilmasini saglar. Fonksiyon bir deger dondurmez.
#
# KOMUT SATIRI GIRIS NOKTASI
# if __name__ == "__main__" blogu, dosya dogrudan program olarak calistirildiginda
# calisir; baska bir modul tarafindan import edildiginde argumanlari okumaz ve
# akis baslatmaz. argparse su secenekleri sunar:
# --max-rows N, CSV'den gonderilecek satir sayisini sinirlar (varsayilan: hepsi);
# --delay-seconds S, mesajlar arasindaki saniye cinsinden gecikmeyi belirler
# (varsayilan: STREAM_DELAY_SECONDS);
# --loop, action="store_true" oldugu icin verilmisse repeat=True yapar ve secilen
# satirlarin surekli yeniden oynatilmasini saglar (varsayilan: kapali).
# Argumanlar parse edildikten sonra stream_transactions'a aktarilir. Secenek
# verilmezse dosyanin tamami bir kez ve varsayilan gecikmeyle gonderilir.
