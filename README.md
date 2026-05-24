# StreamPulse Command Center  
## Real-Time Analytics Backend for Live Streaming Events

StreamPulse is a real-time analytics backend prototype for a Twitch-like live streaming platform. It simulates high-volume viewer, chat, subscription, donation, stream-quality, and GDPR deletion events, streams them through a Kafka-compatible broker, stores them in ClickHouse, transforms them with dbt, exposes analytics through FastAPI, and visualizes the platform through a Grafana/Power BI-style Streamlit command center.

This project was built to demonstrate the backend and data engineering backbone behind a modern live streaming product: real-time event ingestion, low-latency analytics, creator intelligence, investor metrics, GDPR-aware pipelines, and ML-ready feature tables.

---

## Why this project exists

Live streaming platforms are not only video products. Behind every live event there is an analytics system that needs to answer questions such as:

- How many viewers are active right now?
- Which creators are generating the most revenue?
- Are streams buffering or degrading in quality?
- How fast are events reaching the analytics database?
- Which users requested deletion under GDPR?
- Which creator/user features can support future ML models?
- What metrics should product teams and investors track daily?

StreamPulse answers these questions through an end-to-end event-driven analytics architecture.

---

## Key capabilities

- Kafka-compatible event streaming using Redpanda
- Synthetic real-time event simulation for a live streaming platform
- Python stream consumer with validation, pseudonymization, and ClickHouse insertion
- GDPR-aware user hashing and deletion-request tracking
- ClickHouse event store optimized for analytical queries
- dbt transformation layer for staging, marts, and feature tables
- FastAPI backend for analytics endpoints
- Streamlit command center with operational, creator, investor, quality, audience, governance, feature-store, and pipeline-health views
- Dead-letter queue tracking for invalid events
- Local workload testing with 100 to 250+ events/second
- ML-ready feature tables for creator engagement and user behavior

---

## Tech stack

| Layer | Technology |
|---|---|
| Event broker | Redpanda, Kafka-compatible |
| Producer | Python, Faker |
| Consumer | Python, Pydantic, ClickHouse Connect |
| Analytical database | ClickHouse |
| Transformation layer | dbt, dbt-clickhouse |
| Backend API | FastAPI |
| Dashboard | Streamlit, Plotly |
| Local infrastructure | Docker Compose |
| Testing | pytest |
| Privacy design | Pseudonymization, deletion-request exclusion, DLQ tracking |

---

## Architecture

```text
Synthetic Event Simulator
        ↓
Kafka-compatible Redpanda Topic
        ↓
Validation + Pseudonymization Consumer
        ↓
ClickHouse Raw Event Store
        ↓
dbt Transformations
        ↓
Analytics Marts + Feature Tables
        ↓
FastAPI Backend + Streamlit Command Center
```

---

## Dashboard preview

Save screenshots inside the project folder under `img/` using the filenames below. Example: `img/01-live-ops-center.png`.

### Live Ops Center

Real-time operational view of platform activity using ClickHouse ingest-time windows.

![Live Ops Center](img/01-live-ops-center.png)

### Creator Intelligence

Creator-level revenue, engagement, chat activity, subscriptions, donations, and detailed trend inspection.

![Creator Intelligence](img/02-creator-intelligence.png)

### Investor Metrics

Daily active users, paid users, revenue, ARPU, ARPPU, paid conversion, active creators, and active streams.

![Investor Metrics](img/03-investor-metrics.png)

### Stream Quality Monitoring

Operational quality monitoring for buffering, quality switches, viewer joins, and streams with the most quality issues.

![Stream Quality](img/04-stream-quality.png)

### Audience Analytics

Audience distribution by country, device, and content category.

![Audience Analytics](img/05-audience-analytics.png)

### GDPR & Data Governance

Pseudonymized user tracking, deletion request audit, DLQ events, and privacy-aware analytics controls.

![GDPR & Governance](img/06-gdpr-governance.png)

### ML Feature Store

Creator engagement features for future ML models.

![ML Feature Store](img/07-feature-store.png)

### Pipeline Health

ClickHouse table inventory, raw events, mart rows, feature rows, DLQ count, and freshness checks.

![Pipeline Health](img/08-pipeline-health.png)

---

## Dashboard pages

### 1. Live Ops Center

Shows the current operational state of the platform:

- events in the last 5 minutes
- events per second
- active viewers
- active streams
- active creators
- revenue today
- chat messages
- subscriptions
- donations
- event distribution
- top active streams
- processing-lag trend

### 2. Creator Intelligence

Shows creator-level analytics:

- unique viewers
- chat messages
- subscriptions
- donations
- revenue
- chat per viewer
- revenue per viewer
- engagement score
- creator detail trend

### 3. Investor Metrics

Shows product and business metrics:

- DAU
- paid users
- revenue
- ARPU
- ARPPU
- paid conversion rate
- active creators
- active streams
- chat messages

### 4. Stream Quality

Shows stream reliability and quality signals:

- buffering events
- buffering-ended events
- video quality changes
- viewer joins
- buffering rate per 1,000 joins
- top streams with quality issues
- quality issues over time

### 5. Audience Analytics

Shows audience and content distribution:

- users by country
- users by device
- events and revenue by category
- country-level table

### 6. GDPR & Governance

Shows privacy and governance indicators:

- pseudonymized users
- deleted users
- deletion requests
- DLQ events
- raw event count
- deletion request audit

### 7. ML Feature Store

Shows ML-ready creator engagement features:

- unique viewers
- chat messages
- revenue
- subscriptions
- chat per viewer
- revenue per viewer
- engagement score

### 8. Pipeline Health

Shows backend/data platform health:

- raw event count
- DLQ events
- GDPR requests
- pipeline freshness
- creator mart rows
- investor mart rows
- feature rows
- ClickHouse table inventory

---

## Business context

StreamPulse simulates a live streaming platform where creators host streams and viewers interact in real time.

The simulated platform generates events for:

- viewers joining and leaving streams
- chat messages
- subscriptions
- cancellations
- donations
- buffering events
- video quality changes
- GDPR deletion requests

The goal is not static CSV analysis. The goal is to demonstrate how a backend/data platform handles streaming events, analytics freshness, privacy-aware processing, and business reporting.

---

## Event types

The simulator currently generates:

```text
viewer_joined
viewer_left
chat_message_sent
subscription_started
subscription_cancelled
donation_sent
buffering_started
buffering_ended
video_quality_changed
user_delete_requested
```

---

## Kafka-compatible topics

```text
stream.events
stream.gdpr.requests
stream.deadletter.events
```

The current version keeps the topic layout simple. Each event also carries an event domain/type so the design can later be split into separate viewer, chat, creator, payment, quality, and GDPR topics.

---

## GDPR-aware design

StreamPulse does not store direct `user_id` values in ClickHouse analytics tables.

Before storage, the consumer converts:

```text
user_id → user_hash
```

Deletion requests are stored as GDPR events and downstream analytics exclude deleted user hashes where applicable.

The project demonstrates:

- pseudonymized analytics storage
- deletion-request tracking
- downstream exclusion logic
- dead-letter queue monitoring
- audit-oriented event design
- privacy-aware analytics reporting

---

## ClickHouse data model

The central table is:

```text
raw_events
```

Important fields include:

```text
event_id
event_type
event_domain
event_time
ingest_time
user_hash
creator_id
stream_id
session_id
country
device
category
amount_eur
message_length
video_quality
processing_lag_ms
metadata
```

Additional tables include:

```text
gdpr_deletion_requests
deadletter_events
creator_dimension
stream_dimension
```

---

## dbt models

dbt creates staging, marts, and feature tables:

```text
stg_events
stg_active_events
mart_creator_analytics
mart_investor_metrics
mart_realtime_stream_metrics
creator_daily_features
user_engagement_features
```

These models support creator analytics, investor reporting, and ML-ready feature extraction.

---

## FastAPI endpoints

The backend exposes analytics endpoints such as:

```text
GET  /health
GET  /metrics/realtime
GET  /metrics/event-types
GET  /metrics/stream-quality
GET  /metrics/audience
GET  /metrics/pipeline-health
GET  /investor-metrics/daily
GET  /creators/{creator_id}/analytics
GET  /streams/{stream_id}/summary
POST /gdpr/delete-user
GET  /features/creator/{creator_id}
```

Open the API docs at:

```text
http://localhost:8001/docs
```

---

## Local setup

### 1. Clone the repository

```bash
git clone https://github.com/<your-username>/streampulse-realtime-analytics.git
cd streampulse-realtime-analytics
```

### 2. Create and activate Python environment

Windows PowerShell:

```powershell
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

Linux/macOS:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Start Docker services

```powershell
docker compose up -d redpanda clickhouse
```

Check containers:

```powershell
docker ps
```

### 4. Initialize ClickHouse

Windows PowerShell:

```powershell
python scripts/init_clickhouse.py
```

Linux/macOS or systems with `make`:

```bash
make init-db
```

### 5. Start producer

Open a new terminal:

```powershell
cd C:\Users\tatha\Documents\streampulse-realtime-analytics
.venv\Scripts\activate
python services/event-simulator/producer.py --events-per-second 150
```

For final screenshots, use:

```powershell
python services/event-simulator/producer.py --events-per-second 250
```

### 6. Start consumer

Open another terminal:

```powershell
cd C:\Users\tatha\Documents\streampulse-realtime-analytics
.venv\Scripts\activate
python services/stream-consumer/consumer.py
```

### 7. Run dbt transformations

Wait a few minutes after producer and consumer start, then run:

```powershell
cd C:\Users\tatha\Documents\streampulse-realtime-analytics
.venv\Scripts\activate
cd dbt
dbt run --profiles-dir .
cd ..
```

### 8. Start FastAPI

```powershell
cd C:\Users\tatha\Documents\streampulse-realtime-analytics
.venv\Scripts\activate
uvicorn services.backend_api.app.main:app --reload --host 0.0.0.0 --port 8001
```

Open:

```text
http://localhost:8001/docs
```

### 9. Start Streamlit dashboard

```powershell
cd C:\Users\tatha\Documents\streampulse-realtime-analytics
.venv\Scripts\activate
streamlit cache clear
streamlit run dashboard/app.py
```

Open:

```text
http://localhost:8501
```

---

## Useful health-check commands

### ClickHouse connection

```powershell
Invoke-WebRequest "http://localhost:8123/?user=streampulse&password=streampulse&query=SELECT%201" -UseBasicParsing
```

### Total raw events

```powershell
Invoke-WebRequest "http://localhost:8123/?user=streampulse&password=streampulse&query=SELECT%20count()%20FROM%20streampulse.raw_events" -UseBasicParsing
```

### Recent events

```powershell
Invoke-WebRequest "http://localhost:8123/?user=streampulse&password=streampulse&query=SELECT%20count()%20FROM%20streampulse.raw_events%20WHERE%20ingest_time%20%3E=%20now()%20-%20INTERVAL%205%20MINUTE" -UseBasicParsing
```

### Event distribution

```powershell
Invoke-WebRequest "http://localhost:8123/?user=streampulse&password=streampulse&query=SELECT%20event_type,%20count()%20FROM%20streampulse.raw_events%20WHERE%20ingest_time%20%3E=%20now()%20-%20INTERVAL%205%20MINUTE%20GROUP%20BY%20event_type%20ORDER%20BY%20count()%20DESC" -UseBasicParsing
```

### API health

```powershell
Invoke-WebRequest "http://localhost:8001/health" -UseBasicParsing
```

### Re-run dbt

```powershell
cd C:\Users\tatha\Documents\streampulse-realtime-analytics\dbt
dbt run --profiles-dir .
cd ..
```

---

## Example local workload

During local testing, the system was run with:

```text
150 to 250 events/second
150,000+ raw events
100 active creators
~500 active streams
ClickHouse-backed live dashboard
dbt-created analytics marts
GDPR deletion request tracking
0 DLQ events in clean runs
```

The dashboard uses `ingest_time` for live operational metrics because it reflects when events actually reached ClickHouse. This makes the Live Ops Center useful for monitoring pipeline freshness and throughput.

---

## Repository structure

```text
streampulse-realtime-analytics/
│
├── dashboard/
│   └── app.py
│
├── services/
│   ├── event-simulator/
│   │   ├── producer.py
│   │   ├── event_schemas.py
│   │   └── requirements.txt
│   │
│   ├── stream-consumer/
│   │   ├── consumer.py
│   │   ├── validators.py
│   │   ├── pseudonymization.py
│   │   └── requirements.txt
│   │
│   └── backend_api/
│       └── app/
│           ├── main.py
│           ├── db/
│           │   └── clickhouse.py
│           └── routes/
│               ├── health.py
│               ├── metrics.py
│               ├── creators.py
│               ├── gdpr.py
│               └── features.py
│
├── db/
│   └── clickhouse/
│       ├── init.sql
│       ├── materialized_views.sql
│       ├── seed_dimensions.sql
│       └── users.d/
│           └── streampulse-user.xml
│
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   └── models/
│       ├── staging/
│       ├── marts/
│       └── features/
│
├── docs/
│   └── architecture.md
│
├── img/
│   ├── 01-live-ops-center.png
│   ├── 02-creator-intelligence.png
│   ├── 03-investor-metrics.png
│   ├── 04-stream-quality.png
│   ├── 05-audience-analytics.png
│   ├── 06-gdpr-governance.png
│   ├── 07-feature-store.png
│   └── 08-pipeline-health.png
│
├── scripts/
│   └── init_clickhouse.py
│
├── tests/
│
├── docker-compose.yml
├── requirements.txt
├── README.md
└── Makefile
```

---

## How this maps to a Senior Backend Engineer Data/Analytics role

| Job requirement | StreamPulse implementation |
|---|---|
| Kafka event pipelines | Redpanda Kafka-compatible event stream |
| ClickHouse analytics | Raw event store, marts, dashboard queries |
| dbt transformations | Staging, marts, creator analytics, investor metrics, feature tables |
| Backend coding | FastAPI analytics backend |
| GDPR-compliant analytics | Pseudonymized users, deletion requests, downstream exclusion |
| Real-time analytics | Live Ops Center using ClickHouse ingest-time windows |
| Feature store for AI | Creator and user engagement feature tables |
| Investor metrics | DAU, paid users, ARPU, ARPPU, revenue, conversion |
| Stream quality analytics | Buffering, quality switches, affected streams |
| Pipeline health | Raw events, freshness, DLQ, mart row counts |

---

## Current limitations

- The event data is synthetic.
- Redpanda is used as a Kafka-compatible broker for local simplicity.
- Streamlit queries ClickHouse directly for the dashboard.
- Apache Flink is listed as a roadmap item, not implemented in the current version.
- Some metrics are simulated product metrics rather than production-grade billing metrics.

---

## Roadmap

- Add Apache Flink for stateful windowed stream processing.
- Add Schema Registry with Avro/Protobuf event contracts.
- Add OpenLineage for pipeline lineage tracking.
- Add Feast for online/offline feature serving.
- Add Grafana dashboard for operational monitoring.
- Add Go-based analytics microservice.
- Add role-based access control for creator/admin views.
- Add multi-day event simulation for better investor trend analysis.
- Add dbt tests and dbt docs generation.
- Add GitHub Actions CI for tests and linting.

---

## Portfolio positioning

StreamPulse demonstrates how backend engineering, data engineering, analytics schema design, privacy-aware processing, and product metrics come together in a live streaming platform.

It is intended to show the practical backend/data infrastructure behind creator analytics, investor reporting, GDPR-aware event processing, and ML-ready feature generation.
