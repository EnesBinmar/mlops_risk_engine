from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, Request

from src.api.schemas import DataModel
from src.modeling.predictor import FraudPredictor, InvalidTransactionError


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.predictor = FraudPredictor.load()
    yield


app = FastAPI(lifespan=lifespan)


@app.post("/predict")
async def predict(data: DataModel, request: Request) -> dict[str, Any]:
    try:
        return request.app.state.predictor.predict(data.model_dump())
    except InvalidTransactionError as error:
        raise HTTPException(status_code=422, detail=str(error)) from error


# ---------------------------------------------------------------------------
# HTTP API açıklaması
# ---------------------------------------------------------------------------
# FastAPI uygulaması /predict yolunu model tahmini için sunar. lifespan(app),
# uygulama başlarken FraudPredictor.load() çağrısıyla modeli ve scaler'ları bir
# kez yükleyip app.state.predictor alanında tutar; shutdown/başlangıç yönetimini
# FastAPI lifespan bağlamı yürütür.
# predict(data, request) için data, schemas.DataModel ile doğrulanmış 30 ham
# sayısal alandır; request, aynı uygulama örneğinde saklanan predictor'a erişir.
# Başarılı sonuç JSON olarak fraud_probability ve 0/1 prediction alanlarıyla
# döner. Model girdi doğrulama hatası HTTP 422 (Unprocessable Entity) olur.
# Uygulama tek başına Kafka tüketmez; Kafka mesajları consumer modülünde işlenir.
# README'deki varsayılan uvicorn komutu API'yi localhost:8000 üzerinde açar.
