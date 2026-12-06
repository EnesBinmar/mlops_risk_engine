from pydantic import BaseModel


class DataModel(BaseModel):
    Time: float
    V1: float
    V2: float
    V3: float
    V4: float
    V5: float
    V6: float
    V7: float
    V8: float
    V9: float
    V10: float
    V11: float
    V12: float
    V13: float
    V14: float
    V15: float
    V16: float
    V17: float
    V18: float
    V19: float
    V20: float
    V21: float
    V22: float
    V23: float
    V24: float
    V25: float
    V26: float
    V27: float
    V28: float
    Amount: float


# ---------------------------------------------------------------------------
# İstek şeması açıklaması
# ---------------------------------------------------------------------------
# DataModel, hem POST /predict gövdesinin hem de Kafka'dan gelen işlem
# nesnesinin Pydantic v2 doğrulama şemasıdır. Time ve Amount ham alanlardır;
# V1-V28 veri kümesindeki dönüştürülmüş bileşenlerdir. Her alan zorunlu float
# olarak tanımlandığından eksik veya sayıya çevrilemeyen değerler doğrulamadan
# geçmez. Bu şema toplam 30 ham özellik alır; Class hedef alanı değildir ve
# tahmin isteğine/producer mesajına dahil edilmez. Doğrulanmış örnek,
# model katmanına model_dump() ile sözlük olarak aktarılır.
