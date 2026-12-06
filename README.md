# MLOps Risk Engine

Real-time credit-card fraud detection using Kafka, a TensorFlow/Keras model, and FastAPI.

## Model input contract

The producer sends the raw `Time`, `V1` through `V28`, and `Amount` values. The `Class`
label is never sent. Both the API and Kafka consumer use the same preprocessing code:
the model receives `V1` through `V28`, followed by the RobustScaler-transformed `Amount`
and `Time`, in that order. The model, threshold, and scalers are loaded from `notebooks/`.

## Run locally (PowerShell)

Install the Python dependencies and start Kafka:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
docker compose up -d
```

In separate terminals from the project root, start the consumer before the producer:

```powershell
python -m src.streaming.consumer
```

```powershell
python -m src.streaming.producer
```

The producer reads `data/creditcard.csv` and intentionally waits one second between
transactions. To read the entire CSV in order and replay it continuously until
`Ctrl+C`, run:

```powershell
python -m src.streaming.producer --loop
```

The consumer loads the model once and prints/logs each prediction. For a quick
five-row smoke test without a delay:

```powershell
python -m src.streaming.producer --max-rows 5 --delay-seconds 0
```

To run the HTTP prediction API:

```powershell
uvicorn src.api.main:app --reload
```

Send a JSON object containing `Time`, `V1` through `V28`, and `Amount` to `POST /predict`.
The local CSV and notebook artifacts must be present; the dataset is excluded from Git.
Kafka consumer predictions and invalid-message summaries are appended to
`logs/predictions.jsonl`. To watch new entries live:

```powershell
Get-Content .\logs\predictions.jsonl -Wait -Tail 10
```

## Tests

```powershell
python -m unittest discover -s tests -v
```
