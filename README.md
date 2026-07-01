# Acme Ltd — Data Warehouse for Financial Markets Data

A temporal, NoSQL (MongoDB) data warehouse for financial time-series. It ingests
data from free public providers, stores it append-only with full provenance and
bi-temporal versioning, exposes it via a paginated REST API, runs Spark analytics
over it, and answers natural-language questions through an MCP-based LLM assistant.

Covers labs 1–7: modelling, architecture, DAL, ingestion, consumption API,
Spark analytics, and the LLM/MCP assistant.

> **Docs:** [`docs.md`](docs.md) is the full file-by-file reference.
> [`docs/project/`](docs/project/) is a guided onboarding walkthrough for people
> new to the codebase. Lab, lecture, and data-model source material lives under
> [`docs/`](docs/).

## Layout

```
main.py             flask rest api (+ html home, browsers & chat pages)
run_ingest.py       ingest time-series from the free providers
run_analytics.py    spark jobs: yearly aggregation + regression
run_assistant.py    cli chat with the warehouse assistant
run_mcp.py          mcp server (stdio) exposing warehouse tools
_bootstrap.py       puts src/ on sys.path (imported by every entry point)
src/dwh/
  config.py         Settings dataclass loaded from .env (single config source)
  database.py       mongo client, collection names, init_schema (indexes)
  domain/           Asset, DataSource, TimeSeriesRecord (bi-temporal)
  dal/              repositories (append-only, temporal find_latest)
  ingestion/        providers + extract/transform/load pipeline
  api/              WarehouseService + flask app + html templates/static
  analytics/        pyspark aggregation & regression
  llm/              warehouse tools, mcp server, ollama assistant
tests/              unit tests (offline: mongomock + mocked http)
docs/               labs, courses, database_model, project onboarding
```

## Setup

```bash
pip install -r requirements.txt          # runtime
pip install -r requirements-dev.txt      # + test deps

cp .env.example .env                      # then edit .env
```

Set at least `MONGODB_URI` in `.env`. All three ingestion providers (CoinGecko,
Frankfurter, Yahoo) are keyless — **no provider API keys exist or are required**.
The only optional secrets are `OLLAMA_API_KEY` (LLM assistant) and
`SPARK_JAVA_HOME` (Spark). See [`docs.md`](docs.md#6-setup) for the full list of
`.env` keys.

## Run

### REST API (labs 3 & 6)

```bash
python main.py
```

Serves on `http://127.0.0.1:8080`. Open `/` for the endpoint index, `/assets`,
`/data-sources`, `/data`, `/analytics` for the browsers, and `/chat` for the
assistant UI. JSON base path is `/api/v1`:

| Query | Endpoint |
|-------|----------|
| Q1 list assets       | `GET /api/v1/assets?offset=0&limit=20` |
| Q2 asset detail      | `GET /api/v1/assets/<assetId>` |
| Q3 list data sources | `GET /api/v1/data-sources?offset=0&limit=20` |
| Q4 data source detail| `GET /api/v1/data-sources/<dataSourceId>` |
| Q5 time series       | `GET /api/v1/data?assetId=&dataSourceId=&startBusinessDate=&endBusinessDate=&includeAttributes=` |
| Q5 streamed          | add `&stream=true` (NDJSON) |
| Analytics totals     | `GET /api/v1/analytics/totals` |
| Analytics regression | `GET /api/v1/analytics/regression?limit=500` |
| UC4 assistant        | `POST /api/v1/assistant` `{"question": "..."}` |
| Health               | `GET /health` |

Time series returns the latest version per business date, newest first;
`endBusinessDate` is exclusive.

### Ingestion (lab 5)

```bash
python run_ingest.py                          # default keyless symbol set
python run_ingest.py coingecko bitcoin ethereum
python run_ingest.py yahoo AAPL MSFT
python run_ingest.py frankfurter EUR/USD
```

Providers: `coingecko`, `frankfurter`, `yahoo` (all keyless). With no arguments,
the defaults are bitcoin/ethereum/solana, EUR-USD/GBP-USD, and AAPL/MSFT/TSLA.
Ingestion is idempotent (re-running does not duplicate) and records provenance on
every point.

### Spark analytics (lab 7)

Spark needs a **Java 17** JVM (newer Java is unsupported). Point `SPARK_JAVA_HOME`
in `.env` at a JDK 17 install. On Windows, Spark also needs `winutils.exe` +
`hadoop.dll` — place them in `./.hadoop/bin` and they're picked up automatically.

```bash
python run_analytics.py aggregate                          # -> totals collection
python run_analytics.py regression COINGECKO/BITCOIN COINGECKO   # -> regression_results
```

Aggregation groups by (asset, source, year) with count/min/max/avg price.
Regression predicts next-day price from price lags (1–3 days), does a 70/30
train/test split, writes predictions back, and prints R².

### LLM assistant via MCP (lab 1, UC4)

Set `OLLAMA_API_KEY` in `.env` (Ollama Cloud). Then:

```bash
python run_assistant.py "summarize the bitcoin trend this year"
python run_assistant.py                # interactive
```

The assistant is grounded: it only answers from warehouse data, using the same
seven tools the MCP server exposes (`list_assets`, `get_asset`,
`list_data_sources`, `get_data_source`, `fetch_time_series`, `summarize_trends`,
`compare_assets`).

To use the MCP server from an MCP host (e.g. Claude Desktop):

```bash
python run_mcp.py       # stdio transport
```

## Tests

```bash
pytest                  # all offline tests (mongomock + mocked http)
```

Spark tests spin up a local Spark session; set `SPARK_JAVA_HOME` to run them,
otherwise they skip automatically.

## Design notes

- **Temporal / append-only.** Records are never updated or deleted in place.
  An "update" appends a new version (newest `system_time` wins); a "delete"
  appends a marker (`deleted`/`is_deleted`). Reads select the latest version, and
  past snapshots remain reproducible.
- **Bi-temporal.** `business_date` (valid time) + `system_time` (transaction
  time). Time-series partition = `(asset_id, data_source_id)`, clustered by
  business date, with `business_year` available as a shard key.
- **Heterogeneous data.** Indicators live in a flexible `values` map, so
  different asset classes and providers coexist. Data-source attribute metadata
  is derived from ingested data, not hard-coded.
- **Provenance.** Every time-series point stores which provider, endpoint, and
  parameters produced it (API keys redacted).
- **DAL boundary + shared service.** All database queries live in `src/dwh/dal`;
  a single `WarehouseService` wraps them and is reused by the REST API, the LLM
  tools, and the MCP server.
