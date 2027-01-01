# <div align="center">big-data-spark-apache</div>

<div align="center">

**Real-time log intelligence with Apache Spark, Redpanda, and Streamlit**

[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](docker-compose.yml)
[![Apache Spark](https://img.shields.io/badge/Apache-Spark-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Python](https://img.shields.io/badge/Python-3.10%E2%80%933.11-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Streamlit](https://img.shields.io/badge/UI-Streamlit-FF4B4B?logo=streamlit&logoColor=white)](https://streamlit.io/)

</div>

---

## Overview

This project is a streaming AIOps pipeline that turns noisy service logs into focused incidents. It continuously ingests JSON or BGL log events, groups and summarizes activity with Spark, extracts reusable message templates, detects anomalies, and sends only suspicious windows to an LLM for triage.

<div align="center">

| `Ingest` | `Aggregate` | `Detect` | `Triage` | `Visualize` |
|:---:|:---:|:---:|:---:|:---:|
| Redpanda | Spark Streaming | Anomaly engine | Optional LLM | Streamlit |

</div>

---

## Architecture

```text
 Synthetic producer / BGL replay
              |
              v
       Redpanda (logs.raw)
              |
              v
 Spark Structured Streaming
              |
              v
      Template extraction
              |
              v
       Anomaly scoring
         /          \
        v            v
 Parquet lake    (anomalies only)
 SQLite hot store     |
        |              v
        |         LLM triage
        |              |
        |              v
        |    incidents.triaged + SQLite
        |              |
        +------\  /----+
                vv
       Streamlit dashboard (:8501)
```

Spark processes event-time data in `60s` sliding windows, stepped every `10s`, with a `30s` watermark. A rolling z-score, SLO thresholds, and IsolationForest help identify abnormal service behavior.

### Design decisions

> **Redpanda over Kafka + ZooKeeper**  
> It keeps the Kafka-compatible streaming API while requiring less local infrastructure.

> **SQLite WAL over another database service**  
> It provides a simple, transactional hot store for the dashboard and Spark micro-batches without an extra container.

> **Per-service incident cooldowns**  
> Overlapping sliding windows collapse repeat alerts per service into one incident during `INCIDENT_COOLDOWN_SECONDS=45`.

> **No label leakage**  
> BGL ground-truth labels stay in `ground_truth_alert`; they are never exposed to the detector or LLM prompt and are used only for dashboard evaluation.

---

## Project layout

| Path | Purpose |
|---|---|
| `config/settings.py` | Environment-driven configuration |
| `producer/synthetic_producer.py` | Five-service synthetic log generator with fault injection |
| `producer/bgl_replay.py` | Loghub BGL replay producer |
| `src/schema.py` | Log event model, Spark schema, and BGL parser |
| `src/templates.py` | Regex-based dynamic-token template extraction |
| `src/anomaly.py` | Threshold, z-score, IsolationForest, and evaluation metrics |
| `src/llm_triage.py` | Mock, Gemini, OpenAI, and Ollama triage clients |
| `src/storage.py` | Batched SQLite writes and reads |
| `src/streaming_job.py` | PySpark Structured Streaming application |
| `dashboard/app.py` | Streamlit monitoring UI |
| `tests/` | Unit and pipeline smoke tests |

---

## Quick start

### Docker Compose

**Requirements:** Docker Desktop or Docker Engine with the Compose plugin.

```bash
cp .env.example .env
docker compose up --build
```

Open the running services:

| Service | Address |
|---|---|
| Streamlit dashboard | http://127.0.0.1:8501 |
| Redpanda Console | http://127.0.0.1:8080 |
| Kafka bootstrap | `127.0.0.1:9092` |

> [!TIP]
> On Windows, prefer `127.0.0.1` over `localhost` if Docker Desktop resolves localhost to IPv6 (`::1`) and the browser cannot connect.

The synthetic producer runs in `auto` mode and rotates through these fault scenarios:

- `db_pool_exhaustion`
- `auth_outage`
- `memory_leak`
- `cascading_503`

<details>
<summary><strong>Stop the stack</strong></summary>

```bash
docker compose down
```

</details>

<details>
<summary><strong>Reset Spark state and local data</strong></summary>

```powershell
docker compose down
Remove-Item .\data\aiops.db*, .\data\checkpoints, .\data\lake -Recurse -Force -ErrorAction SilentlyContinue
docker compose up --build -d
```

</details>

---

## Running locally

> [!IMPORTANT]
> Requires Python `3.10-3.11` and Java `17`. PySpark `3.5` does not support Python `3.12+` reliably.

File mode streams rotated `.jsonl` batches from `data/incoming` and does not require Redpanda.

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

Run each process in a separate terminal:

<table>
<tr>
<td width="33%">

**1. Spark job**

```bash
python -m src.streaming_job --source file
```

</td>
<td width="33%">

**2. Log generator**

```bash
python -m producer.synthetic_producer --mode file --rate 25 --scenario auto
```

</td>
<td width="34%">

**3. Dashboard**

```bash
streamlit run dashboard/app.py
```

</td>
</tr>
</table>

---

## Replay Loghub BGL logs

A compact sample is available at `data/sample_bgl.log`. The full dataset is available from [Loghub on Zenodo](https://zenodo.org/records/8196385).

```bash
python -m producer.bgl_replay --input ./data/sample_bgl.log --mode kafka --rate 50
```

Use `--mode file` when running without Redpanda. After windows arrive, open **Benchmark Evaluation** in the dashboard to inspect precision, recall, and F1.

---

## LLM providers

The default `mock` provider matches known error templates locally, so the complete pipeline can be tested without an API key.

| Provider | Configuration |
|---|---|
| Mock | `LLM_PROVIDER=mock` |
| Gemini | `LLM_PROVIDER=gemini`, `LLM_MODEL=gemini-2.5-flash`, `LLM_API_KEY=...` |
| OpenAI | `LLM_PROVIDER=openai`, `LLM_MODEL=gpt-4o-mini`, `LLM_API_KEY=...` |
| Ollama | `LLM_PROVIDER=ollama`, `LLM_MODEL=llama3.1`, `LLM_BASE_URL=http://localhost:11434/v1` |

If a real provider fails or times out, the pipeline falls back to mock triage instead of crashing the stream.

---

## Configuration

Defaults are maintained in `.env.example` and [`config/settings.py`](config/settings.py).

| Variable | Default | Description |
|---|---:|---|
| `SPARK_TRIGGER_SECONDS` | `10` | Micro-batch interval |
| `SPARK_WINDOW_SECONDS` | `60` | Sliding window size |
| `SPARK_SLIDE_SECONDS` | `10` | Sliding window step |
| `SPARK_WATERMARK_SECONDS` | `30` | Late-event allowance |
| `SPARK_LOG_LEVEL` | `ERROR` | Set to `WARN` for Spark warnings |
| `INCIDENT_COOLDOWN_SECONDS` | `45` | Repeat-alert suppression window |
| `ANOMALY_ERROR_RATE_THRESHOLD` | `0.15` | Error-rate anomaly threshold |
| `ANOMALY_LATENCY_P95_THRESHOLD_MS` | `1500` | P95 latency threshold |

---

## Testing

```bash
pytest -v
```

The suite covers BGL parsing and label isolation, template extraction, anomaly detection, mock triage and fallback behavior, overlapping-window deduplication, and SQLite persistence. Kafka and a running JVM are not required.

---

## Roadmap

- [ ] Replace plain Parquet appends with Delta Lake
- [ ] Send `CRITICAL` incidents to Slack or Discord
- [ ] Persist IsolationForest state across restarts
- [ ] Evaluate Drain3 for messier production log templates
