# MLOps Risk Engine

Real-time credit-card fraud detection with Kafka, a TensorFlow/Keras model, and
a FastAPI prediction endpoint. The Kafka consumer and HTTP API share the same
input validation, feature preprocessing, model, and decision threshold. Actually this project design for
real streaming data but we just have this prepared creditcard.csv data so we build project on it.

## How it works

The project has two ways to submit a transaction:

1. **Streaming:** the producer reads rows from `data/creditcard.csv`, converts
   them to JSON, and publishes them to Kafka's `transactions` topic. The
   consumer validates each message, obtains a prediction, and appends the
   result to `logs/predictions.jsonl`.
2. **HTTP:** a client sends a transaction to `POST /predict`. FastAPI validates
   the request and returns the prediction as a JSON response.

Both paths use `FraudPredictor` from `src/modeling/predictor.py`. It scales
`Amount` and `Time`, arranges the 30 model features in the required order, and
applies the saved decision threshold.

## Architecture

```mermaid
flowchart LR
    CSV["data/creditcard.csv"] --> Producer["Kafka producer"]
    Producer --> Topic[["Kafka topic: transactions"]]
    Topic --> Consumer["Kafka consumer"]
    Consumer --> ConsumerValidation["Pydantic validation"]
    ConsumerValidation --> Predictor["Shared FraudPredictor"]
    Predictor --> ConsumerOutput["Terminal + predictions.jsonl"]

    Client["HTTP client"] --> API["FastAPI: POST /predict"]
    API --> APIValidation["Pydantic validation"]
    APIValidation --> Predictor
    Predictor --> HTTPResult["JSON prediction response"]

    Artifacts["Model + scalers + threshold"] --> Predictor
    Zookeeper["ZooKeeper"] --- Kafka["Kafka broker"]
    Topic --- Kafka
```

Kafka and ZooKeeper are started by Docker Compose. Model artifacts are loaded
when the consumer starts and when the API application starts. The API does not
send messages to Kafka; it predicts directly using the shared model code.

## Input and model schema

Every transaction must contain these **30 numeric fields**:

| Input field(s) | Type | Meaning/use |
| --- | --- | --- |
| `Time` | number | Raw time value; transformed by the saved time scaler |
| `V1` through `V28` | number each | Precomputed transaction features passed through unchanged |
| `Amount` | number | Raw transaction amount; transformed by the saved amount scaler |

All fields are required by the Pydantic `DataModel`. The dataset's `Class`
target label is deliberately excluded from API requests and Kafka messages.

The preprocessing layer sends the model a single `float32` sample with shape
`(1, 30)`. The feature order is important:

```text
V1, V2, ..., V28, scaled_Amount, scaled_Time
```

The raw input order used by the producer and API schema is:

```text
Time, V1, V2, ..., V28, Amount
```

Successful predictions have the following response/log fields:

| Field | Type | Description |
| --- | --- | --- |
| `fraud_probability` | number | Score returned by the model |
| `prediction` | integer (`0` or `1`) | `1` when the score is greater than or equal to the saved threshold; otherwise `0` |

The HTTP endpoint returns these two prediction fields. Kafka log records also
include event metadata such as timestamp, topic, partition, and offset.

## Project components

| Path | Responsibility |
| --- | --- |
| `src/modeling/predictor.py` | Loads model artifacts, validates and preprocesses transactions, and returns predictions |
| `src/api/schemas.py` | Defines the required 30-field Pydantic request/message schema |
| `src/api/main.py` | Provides the FastAPI `POST /predict` endpoint |
| `src/streaming/producer.py` | Reads CSV rows and publishes transaction messages to Kafka |
| `src/streaming/consumer.py` | Consumes Kafka messages, validates them, predicts, and writes JSON Lines logs |
| `docker-compose.yml` | Starts ZooKeeper and the Kafka broker |

## Data and model files

Place the dataset at:

```text
data/creditcard.csv
```

The predictor expects these trained artifacts under `notebooks/`:

```text
notebooks/best_dnn_model.keras
notebooks/best_threshold.pkl
notebooks/robust_scaler_amount.pkl
notebooks/robust_scaler_time.pkl
```

The model, scaler, and threshold files must come from the same training setup
so that preprocessing and classification use compatible artifacts. The dataset
and generated model artifacts may be excluded from Git; provide them locally
before starting the producer, consumer, or API.

## Run locally (PowerShell)

### 1. Install dependencies

From the project root:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 2. Start Kafka

```powershell
docker compose up -d
```

This starts ZooKeeper and Kafka. The application connects to the broker at
`localhost:9092`.

### 3. Start the streaming consumer and producer

Open separate terminals from the project root. Start the consumer first so it
is ready to receive messages:

```powershell
python -m src.streaming.consumer
```

Then start the producer:

```powershell
python -m src.streaming.producer
```

By default, the producer reads the CSV in row order, sends every row once, and
waits one second between messages. The consumer loads the predictor, listens to
the `transactions` topic, and prints each event while appending it to
`logs/predictions.jsonl`.

Useful producer options:

| Option | Description |
| --- | --- |
| `--max-rows N` | Send at most `N` rows; useful for a short smoke test |
| `--delay-seconds S` | Set the delay between messages; use `0` for no delay |
| `--loop` | Replay the selected rows continuously until interrupted |

For example, send five rows without a delay:

```powershell
python -m src.streaming.producer --max-rows 5 --delay-seconds 0
```

Replay the complete CSV until `Ctrl+C`:

```powershell
python -m src.streaming.producer --loop
```

### 4. Start the HTTP API

Run the API from the project root:

```powershell
uvicorn src.api.main:app --reload
```

The endpoint is available at `http://127.0.0.1:8000/predict`. FastAPI's
interactive API documentation is available at `http://127.0.0.1:8000/docs`.
Send a JSON request containing all 30 required fields described above. A
successful request returns `fraud_probability` and `prediction`. Invalid
request data is rejected by Pydantic; invalid model input is returned as an
HTTP 422 response.

## Prediction logs

Kafka consumer events are written as one JSON object per line to:

```text
logs/predictions.jsonl
```

Successful records include `status: "predicted"` and the prediction fields.
Invalid messages include `status: "invalid"` and error details. The consumer
also records the event timestamp and Kafka topic/partition/offset. To follow
the log as new events arrive:

```powershell
Get-Content .\logs\predictions.jsonl -Wait -Tail 10
```

## Tests

Run the test suite from the project root:

```powershell
python -m unittest discover -s tests -v
```
