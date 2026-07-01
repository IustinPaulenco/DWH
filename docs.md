# Acme DWH — Project Guide

An extensive guide to the **Data Warehouse for Financial Markets Data**: what it
is, how it's built, what every file does, and how to run each part.

> New to the project? Start with [`docs/project/`](docs/project/) for a guided
> onboarding walkthrough, then come back here for the file-by-file reference.

---

## 1. What this project is

A temporal, NoSQL data warehouse for financial time-series. It:

1. **Ingests** daily market data (prices, volumes, FX rates) from free public
   providers.
2. **Stores** it in MongoDB, append-only, with bi-temporal versioning and full
   provenance.
3. **Exposes** it through a paginated REST API and an HTML explorer.
4. **Analyses** it with Apache Spark (aggregation + a regression forecast).
5. **Explains** it in natural language through an LLM assistant that calls the
   warehouse via MCP-style tools.

It implements labs 1–7 of the course:

| Lab | Topic | Where it lives |
|-----|-------|----------------|
| 1 | Project scope + UC4 (LLM/MCP) | `src/dwh/llm/` |
| 2 | Conceptual → schema modelling | `src/dwh/domain/`, `src/dwh/database.py` |
| 3 | System architecture | overall layering (below) |
| 4 | Data Access Layer | `src/dwh/dal/` |
| 5 | Ingestion process | `src/dwh/ingestion/` |
| 6 | Consumption API | `src/dwh/api/` |
| 7 | Spark analytics & ML | `src/dwh/analytics/` |

The reference material for each lab lives under [`docs/labs/`](docs/labs/), the
course lecture notes under [`docs/courses/`](docs/courses/), and the data-model
write-ups under [`docs/database_model/`](docs/database_model/).

---

## 2. Technologies used

| Concern | Technology | Why |
|---------|-----------|-----|
| Language | **Python 3.12** | matches the existing code, minimal ceremony |
| Storage | **MongoDB** (Atlas or local), driver **pymongo ≥ 4.8** | mandatory NoSQL; flexible documents fit heterogeneous indicators |
| REST API | **Flask ≥ 3.0** | small, serves both JSON and HTML |
| HTTP client (ingestion + LLM) | **requests ≥ 2.31** | call provider REST APIs and Ollama |
| Analytics | **Apache Spark** via **PySpark ≥ 3.5** + **mongo-spark-connector** | external analytics engine, reads/writes Mongo, no Docker |
| ML | **Spark MLlib** (`LinearRegression`) | next-day price forecast |
| LLM tools protocol | **MCP** (`mcp ≥ 1.2`, FastMCP, stdio) | expose warehouse capabilities as tools |
| LLM model | **Ollama Cloud** (`gpt-oss:120b`) over HTTP via `requests` | tool-calling assistant, grounded in warehouse data |
| Config | **python-dotenv ≥ 1.0** | load `.env` |
| Tests | **pytest ≥ 8.0**, **mongomock ≥ 4.1**, **responses ≥ 0.25** | fully offline unit tests (no DB, no network) |
| Spark JVM | **JDK 17** (Temurin) | Spark requires Java 17; a newer system Java is too new |

**No Docker anywhere.** Spark runs locally; MongoDB is Atlas (or a local install).

---

## 3. Architecture at a glance

```
                    ┌──────────── Producers (external) ────────────┐
                    │ CoinGecko (crypto) · Frankfurter (FX)         │
                    │ Yahoo Finance (stocks) — all keyless          │
                    └───────────────────┬──────────────────────────┘
                                        │  extract
                       ┌────────────────▼─────────────────┐
                       │  Ingestion (ETL)  src/dwh/ingestion│
                       │  extract → transform → load        │
                       └────────────────┬───────────────────┘
                                        │ via DAL only
                       ┌────────────────▼───────────────────┐
                       │  Data Access Layer  src/dwh/dal     │
                       │  repositories, append-only, temporal │
                       └────────────────┬───────────────────┘
                                        │
                       ┌────────────────▼───────────────────┐
                       │  MongoDB   collections:             │
                       │  assets · data_sources · data       │
                       │  totals · regression_results        │
                       └───┬───────────────┬─────────────┬──┘
              reads/writes │               │ reads       │ reads
           ┌───────────────▼──┐   ┌────────▼───────┐ ┌───▼──────────────┐
           │ REST API (Flask) │   │ Spark analytics│ │ LLM assistant    │
           │ src/dwh/api      │   │ src/dwh/analytics│ │ + MCP server     │
           │ Q1–Q5, streaming │   │ aggregate + ML │ │ src/dwh/llm      │
           └──────────────────┘   └────────────────┘ └──────────────────┘
```

**Key rule:** every database query lives in the DAL. Ingestion, the API, Spark
(via the connector), and the assistant never talk to Mongo directly — they go
through repositories or the shared `WarehouseService`.

**The shared service.** `WarehouseService` (`src/dwh/api/service.py`) wraps the
repositories with the Q1–Q5 read logic and knows nothing about Flask. The REST
app, the LLM tools, and the MCP server all sit on top of it, so business logic is
written once and reused three ways.

---

## 4. Data model

Three logical entities, each stored in its own collection, plus two collections
written by the Spark jobs.

### `assets` — financial instruments
Versioned by `system_time`. The newest version is "current".
```
asset_id      "COINGECKO/BITCOIN"   (logical/partition key)
symbol        "BITCOIN"
asset_class   "crypto" | "stock" | "fx"
region, description
attributes    { … flexible type-specific fields … }
is_deleted    false
system_time   2026-07-01T…Z         (transaction time)
```

### `data_sources` — providers (provenance)
```
data_source_id  "COINGECKO"
name, description, api_endpoint
attribute_names ["price","volume","market_cap"]   (discovered from ingested data)
attributes      { … flexible provider metadata … }
is_deleted, system_time
```

### `data` — time-series points (highest volume)
Bi-temporal, append-only. Partition = `(asset_id, data_source_id)`.
```
asset_id, data_source_id
business_date  2026-07-01   (VALID time — when true in the market)
business_year  2026         (shard key for large partitions)
values        { "close": 60090.8, "volume": 3.6e10 }   (heterogeneous)
provenance    { provider, endpoint, params }            (API keys redacted)
deleted       false
system_time   2026-07-01T…Z   (TRANSACTION time — when we stored it)
```

**Analytics outputs** (written by Spark):
- `totals` — yearly aggregates (count/min/max/avg price per asset+source+year).
- `regression_results` — next-day predictions (business_date, price, label, prediction).

### Indexes (`init_schema`)
Created idempotently at startup by `database.init_schema`:

| Collection | Index | Named | Purpose |
|-----------|-------|-------|---------|
| `assets` | `asset_id ↑, system_time ↓` | `asset_latest` | find newest version |
| `assets` | `asset_id ↑` | `asset_id` | list by id |
| `data_sources` | `data_source_id ↑, system_time ↓` | `data_source_latest` | find newest version |
| `data_sources` | `data_source_id ↑` | `data_source_id` | list by id |
| `data` | `asset_id ↑, data_source_id ↑, business_date ↓, system_time ↓` | `data_partition_time` | Q5 range + latest selection |
| `data` | `business_year ↑` | `data_business_year` | shard key |

### Temporal rules (enforced everywhere)
- Records are **never updated or deleted in place**.
- An "update" **appends a new version** (`system_time` newer).
- A "delete" **appends a marker** (`deleted`/`is_deleted = true`).
- `find_latest` returns the newest `system_time` (for time-series, newest
  `business_date` then newest `system_time`; ties broken deterministically).
- Past snapshots stay reproducible; deletions hide records from reads but keep
  history.

---

## 5. File-by-file reference

### Repo root — entry points & config
| File | Purpose |
|------|---------|
| `main.py` | Flask REST API entry point (`python main.py`, `debug=True`). |
| `run_ingest.py` | Ingest time-series from providers into the warehouse. |
| `run_analytics.py` | Run Spark jobs: `aggregate` or `regression`. |
| `run_assistant.py` | CLI chat with the LLM assistant (one-shot or interactive). |
| `run_mcp.py` | Start the MCP server (stdio) for an MCP host. |
| `_bootstrap.py` | Puts `src/` on `sys.path` so scripts run without an install. |
| `requirements.txt` | Runtime dependencies. |
| `requirements-dev.txt` | Runtime + test dependencies. |
| `pytest.ini` | Test config (`pythonpath=src`, disables cache). |
| `.env` / `.env.example` | Secrets & settings (URI, model, Spark). `.env` is git-ignored. |
| `README.md` | Quick-start. |
| `docs.md` | This guide. |
| `docs/` | Reference material + onboarding (`courses/`, `labs/`, `database_model/`, `project/`). |
| `.hadoop/bin/` | `winutils.exe` + `hadoop.dll` for Spark on Windows (git-ignored). |

### `src/dwh/` — the package
| File | Purpose |
|------|---------|
| `config.py` | `Settings` frozen dataclass, loaded from `.env`. Single config source; `settings` singleton. |
| `database.py` | Mongo client, `get_client`/`get_db`/`ping`, `init_schema` (indexes), collection name constants. |

### `src/dwh/domain/` — domain objects (storage-agnostic)
| File | Purpose |
|------|---------|
| `asset.py` | `Asset` dataclass + `to_document`/`from_document`. |
| `data_source.py` | `DataSource` dataclass (incl. `attribute_names`, `attributes`). |
| `time_series.py` | `TimeSeriesRecord` (bi-temporal; `business_year` derived; date coercion). |

### `src/dwh/dal/` — Data Access Layer (Lab 4)
| File | Purpose |
|------|---------|
| `base.py` | `WarehouseRepository[E, K]` contract: `save`, `delete`, `delete_all`, `find_latest`, `find_all`. |
| `asset_repo.py` | `AssetRepository` + `list_ids` (Q1, paginated) + temporal delete markers. |
| `data_source_repo.py` | `DataSourceRepository` + `list_ids` (Q3) + `register_attributes` (idempotent attribute-set versioning). |
| `time_series_repo.py` | `TimeSeriesRepository` (`PartitionKey` NamedTuple key): `save_many`/`upsert_many` (batch, idempotent), `find_range` (Q5 latest-per-date, streamed). |

### `src/dwh/ingestion/` — ETL (Lab 5)
| File | Purpose |
|------|---------|
| `providers/base.py` | `Provider` base + `RawSeries`/`RawPoint` canonical extract types. |
| `providers/coingecko.py` | `CoinGeckoProvider` — crypto (keyless). |
| `providers/frankfurter.py` | `FrankfurterProvider` — FX rates (keyless). |
| `providers/yahoo.py` | `YahooFinanceProvider` — stocks/OHLCV (keyless). |
| `providers/__init__.py` | `PROVIDERS` registry keyed by `provider_id`. |
| `transformer.py` | `RawSeries` → `Asset` / `DataSource` / `TimeSeriesRecord` (`asset_id_for`, `to_asset`, `to_data_source`, `to_records`). |
| `pipeline.py` | `IngestionPipeline` (orchestration) + `IngestionStats` (observability). |

> **Only three providers exist, and all are keyless.** There is no Alpha Vantage,
> TwelveData, or Polygon integration and no provider API-key settings.

### `src/dwh/api/` — REST consumption (Lab 6)
| File | Purpose |
|------|---------|
| `service.py` | `WarehouseService`: Q1–Q5 logic + streaming + analytics reads. Reused by the assistant/MCP. |
| `app.py` | `create_app` factory: JSON endpoints, HTML page routes, pagination, `init_schema` on boot. |
| `templates/` | Jinja pages: `base.html` (nav layout), `home.html`, `assets.html` (Q1/Q2), `sources.html` (Q3/Q4), `data.html` (Q5), `analytics.html` (Lab 7 Spark results), `chat.html` (UC4). |
| `static/style.css`, `static/app.js` | Shared stylesheet and fetch/DOM helpers used by all pages. |

### `src/dwh/analytics/` — Spark (Lab 7)
| File | Purpose |
|------|---------|
| `session.py` | `build_session` (Mongo connector, JDK17/winutils wiring), `read_collection`, `write_collection`. |
| `aggregate.py` | Use case A: group by (asset, source, year), count/min/max/avg price → `totals` (overwrite). Auto-picks price field from `close`/`price`/`rate`. |
| `regression.py` | Use case B: price-lag features (lags 1–3), `LinearRegression`, 70/30 split, next-day forecast → `regression_results` (append). Prints R². |

### `src/dwh/llm/` — assistant (Lab 1, UC4)
| File | Purpose |
|------|---------|
| `tools.py` | Seven warehouse capabilities as plain functions + `TOOLS` registry. Shared by MCP + assistant; `set_service` hook for tests. |
| `mcp_server.py` | FastMCP server (`acme-dwh`) registering those tools over stdio. |
| `assistant.py` | Ollama Cloud client: builds tool schemas, runs the streaming tool-call loop, emits progress events, returns grounded answers. |

### `tests/` — offline unit tests
| File | Covers |
|------|--------|
| `conftest.py` | `db` fixture = in-memory `mongomock` with indexes applied. |
| `dal/test_repositories.py` | Save→find_latest→find_all, temporal delete, Q5 latest-per-date, idempotent upsert, `register_attributes`. |
| `ingestion/test_providers.py` | Each provider parses its response (HTTP mocked); all keyless providers available. |
| `ingestion/test_pipeline.py` | Load asset/source/records, idempotency, attribute versioning, failure handling, empty-series skip. |
| `api/test_api.py` | Q1–Q5, pagination, latest-version selection, end-exclusive range, streaming, `/health`. |
| `analytics/test_analytics.py` | Aggregation + regression DataFrame logic (real local Spark; skips without a JVM). |
| `llm/test_tools.py` | Tool outputs, schema generation, assistant tool-call loop (mocked transport). |

---

## 6. Setup

```bash
# 1. dependencies
pip install -r requirements.txt          # runtime
pip install -r requirements-dev.txt      # + tests

# 2. configuration
cp .env.example .env
#   edit .env → set MONGODB_URI (required)
#   optional: OLLAMA_API_KEY (assistant), SPARK_JAVA_HOME (Spark)
```

Minimum to start: `MONGODB_URI`. The three keyless providers and the whole API
work with nothing else set.

### `.env` keys
These are the **only** keys the code reads (see `src/dwh/config.py`):

| Key | Default | Needed for |
|-----|---------|-----------|
| `MONGODB_URI` | `mongodb://localhost:27017` | everything |
| `MONGODB_DB` | `dwh` | everything |
| `API_HOST` | `127.0.0.1` | REST API |
| `API_PORT` | `8080` | REST API |
| `API_DEFAULT_LIMIT` | `20` | pagination default |
| `API_MAX_LIMIT` | `500` | pagination cap |
| `OLLAMA_HOST` | `https://ollama.com` | LLM assistant |
| `OLLAMA_API_KEY` | (none) | LLM assistant (required for live calls) |
| `OLLAMA_MODEL` | `gpt-oss:120b` | LLM assistant |
| `SPARK_MASTER` | `local[*]` | Spark analytics |
| `SPARK_JAVA_HOME` | (none) | Spark analytics (point at a JDK 17) |
| `SPARK_MONGO_CONNECTOR` | `org.mongodb.spark:mongo-spark-connector_2.13:10.4.0` | Spark analytics |

There are **no provider API-key settings** — every ingestion provider is keyless.

---

## 7. How to run each part

### 7.1 REST API
```bash
python main.py
```
- Home / endpoint index: `http://127.0.0.1:8080/`
- Assets / Sources / Data browsers: `/assets`, `/data-sources`, `/data`
- Analytics viewer: `/analytics`
- Chat UI: `http://127.0.0.1:8080/chat`
- Health: `GET /health` → `{status, database}`

JSON endpoints (base `/api/v1`):

| Query | Endpoint |
|-------|----------|
| Q1 list assets | `GET /assets?offset=0&limit=20` |
| Q2 asset detail (all versions) | `GET /assets/<assetId>` |
| Q3 list data sources | `GET /data-sources?offset=0&limit=20` |
| Q4 data source detail (all versions) | `GET /data-sources/<dataSourceId>` |
| Q5 time series | `GET /data?assetId=&dataSourceId=&startBusinessDate=YYYY-MM-DD&endBusinessDate=YYYY-MM-DD&includeAttributes=false` |
| Q5 streamed | add `&stream=true` → NDJSON |
| Analytics totals | `GET /analytics/totals` |
| Analytics regression | `GET /analytics/regression?limit=500` |
| UC4 assistant | `POST /api/v1/assistant` body `{"question": "..."}` |

Q5 returns the **latest version per business date**, **newest first**;
`endBusinessDate` is **exclusive**. `limit` is clamped to `API_MAX_LIMIT`.

Example:
```bash
curl "http://127.0.0.1:8080/api/v1/data?assetId=COINGECKO/BITCOIN&dataSourceId=COINGECKO&startBusinessDate=2026-06-01&endBusinessDate=2026-07-02&includeAttributes=true"
```

### 7.2 Ingestion
```bash
python run_ingest.py                              # default keyless set
python run_ingest.py coingecko bitcoin ethereum
python run_ingest.py frankfurter EUR/USD GBP/USD
python run_ingest.py yahoo AAPL MSFT
```
Providers: `coingecko`, `frankfurter`, `yahoo` (all keyless). With no arguments,
the default set is ingested:

| Provider | Default symbols |
|----------|-----------------|
| `COINGECKO` | bitcoin, ethereum, solana |
| `FRANKFURTER` | EUR/USD, GBP/USD |
| `YAHOO` | AAPL, MSFT, TSLA |

Prints per-provider stats (`fetched / stored / skipped / failures`) and any
errors. Idempotent: re-running the same symbols stores nothing new (`upsert_many`
keyed on asset+source+date+values+deleted).

### 7.3 Spark analytics
Requires **JDK 17** (`SPARK_JAVA_HOME` in `.env`). On Windows, `winutils.exe` +
`hadoop.dll` must be in `./.hadoop/bin` (auto-detected).
```bash
python run_analytics.py aggregate
python run_analytics.py regression COINGECKO/BITCOIN COINGECKO
```
- `aggregate` → `totals` collection (count/min/max/avg price per asset+source+year),
  overwritten each run.
- `regression <assetId> <dataSourceId>` → `regression_results` collection
  (business_date, price, label, prediction), appended each run; prints the model R².

### 7.4 LLM assistant (MCP)
Set `OLLAMA_API_KEY`. Then:
```bash
python run_assistant.py "summarize the bitcoin trend this year"
python run_assistant.py            # interactive REPL (ctrl-c to quit)
```
Or use the browser chat at `/chat`, or `POST /api/v1/assistant`.

To connect an external MCP host (e.g. Claude Desktop) to the server:
```bash
python run_mcp.py                  # stdio transport
```
Tools exposed (same seven for assistant + MCP): `list_assets`, `get_asset`,
`list_data_sources`, `get_data_source`, `fetch_time_series`, `summarize_trends`,
`compare_assets`. The assistant is **grounded** — it answers only from these
tools, not generic finance text.

### 7.5 Tests
```bash
pytest                             # all offline tests
```
Spark tests run a real local Spark session; set `SPARK_JAVA_HOME` to include
them, otherwise they skip automatically. Everything else needs no DB and no
network (mongomock + mocked HTTP).

---

## 8. End-to-end demo flow

```bash
# 1. ingest a year of bitcoin
python run_ingest.py coingecko bitcoin

# 2. explore via API
python main.py &                   # then open http://127.0.0.1:8080/
curl "http://127.0.0.1:8080/api/v1/assets"

# 3. analytics
python run_analytics.py aggregate
python run_analytics.py regression COINGECKO/BITCOIN COINGECKO

# 4. ask the assistant (needs OLLAMA_API_KEY)
python run_assistant.py "compare bitcoin and ethereum this year"
```

---

## 9. Design decisions & rationale

- **Append-only + bi-temporal** satisfies the temporal-warehouse requirement:
  no destructive writes, reproducible history, deletion via markers.
- **Flexible `values`/`attributes` maps** handle heterogeneous indicators across
  asset classes and providers without schema changes.
- **Provenance on every point** (provider, endpoint, params) enables data-lineage
  tracing; API keys are redacted before storage.
- **DAL as the only query location** keeps the storage engine swappable and the
  rest of the platform testable.
- **One shared `WarehouseService`** means the REST API, the LLM tools, and the
  MCP server reuse identical read logic.
- **Idempotent ingestion** (`upsert_many` keyed on asset+source+date+values+deleted)
  makes ETL safe to re-run.
- **Attribute-set versioning** (`register_attributes`) records schema drift on a
  data source only when a genuinely new field appears.
- **Database-side pagination & Q5 aggregation** avoid loading whole collections
  into memory; `find_range` streams in 500-doc batches.
- **Spark separated from storage** via the Mongo connector — analytics scale
  independently and write results back as new collections.
- **Deterministic "latest" sorts** make version selection reproducible even when
  two versions share a `system_time`.

---

## 10. Known operational notes

- **Java version**: Spark needs JDK 17; a newer system JDK (e.g. 25) fails at
  runtime. Point `SPARK_JAVA_HOME` at a JDK 17.
- **Windows + Spark**: needs `winutils.exe`/`hadoop.dll` in `./.hadoop/bin`.
  Harmless "Failed to delete temp dir" warnings can appear at Spark shutdown.
- **Yahoo Finance** occasionally returns HTTP 429 (rate limit); ingestion records
  it as a failure and continues — re-run later.
- **Live LLM** requires a valid `OLLAMA_API_KEY`; without it, the tool layer and
  MCP server still work (and are unit-tested), only the model call is unavailable.
