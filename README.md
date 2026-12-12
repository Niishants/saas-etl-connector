# Automated SaaS API Connector & ETL Pipeline

Extensible, incremental, idempotent ETL for SaaS APIs. This project pulls records from
**GitHub**, **Stripe**, and **HubSpot**, flattens nested JSON into relational tables, and
upserts everything into **MySQL 8.0** — orchestrated by a **FastAPI** control plane.

The connector layer is driven by a single template method, so a fourth integration only
needs the source-specific auth, pagination, and cursor logic.

## Architecture

```mermaid
flowchart LR
    subgraph API["FastAPI control plane"]
        SYNC["POST /sync/{connector}/{stream}"]
        STATUS["GET /sync/status"]
    end

    subgraph CORE["Core engine"]
        BASE["BaseConnector.run_sync()"]
        HTTP["ResilientHttpClient\nhttpx + tenacity"]
        NORM["Normalizer\nflatten + child tables"]
        STATE["StateManager\n_etl_sync_state"]
        LOAD["Loader\ndynamic DDL + UPSERT"]
    end

    subgraph SRC["SaaS sources"]
        GH["GitHub\nBearer + Link header"]
        ST["Stripe\nBasic auth + starting_after"]
        HS["HubSpot\nBearer + paging.next.after"]
    end

    DB[("MySQL 8.0")]

    SYNC --> BASE
    STATUS --> STATE
    BASE --> GH
    BASE --> ST
    BASE --> HS
    BASE --> HTTP
    BASE --> NORM
    BASE --> STATE
    BASE --> LOAD
    HTTP --> SRC
    STATE --> DB
    LOAD --> DB
```

```text
saas-etl-connector/
├── docker-compose.yml          # FastAPI + MySQL 8.0
├── Dockerfile
├── requirements.txt
├── .env.example
├── pytest.ini
├── app/
│   ├── main.py                 # FastAPI endpoints + connector factory
│   ├── config.py               # Pydantic settings
│   ├── core/
│   │   ├── base_connector.py   # ABC + run_sync() template method
│   │   ├── http_client.py      # httpx + tenacity, 429/5xx/Retry-After
│   │   ├── normalizer.py       # JSON flattening + child-table splitter
│   │   └── state_manager.py    # _etl_sync_state cursors and job status
│   ├── connectors/
│   │   ├── github.py
│   │   ├── stripe.py
│   │   └── hubspot.py
│   └── db/
│       ├── connection.py       # SQLAlchemy engine + pooling
│       └── loader.py           # dynamic CREATE TABLE + ON DUPLICATE KEY UPDATE
└── tests/
    ├── test_normalizer.py
    ├── test_http_client.py
    ├── test_pagination.py
    ├── test_loader.py
    └── test_base_connector.py
```

## Quick start

```bash
cp .env.example .env          # add at least one source API token
docker compose up --build
```

The API is on <http://localhost:8000> (Swagger at `/docs`), MySQL is on `localhost:3306`.
The app waits for MySQL to become healthy, retries the schema init if the database is still
starting, and creates `_etl_sync_state` on startup. Stream tables are created lazily on the
first sync of each stream.

`.env` is optional: without it the API still boots (all sources show `configured: false`).
Copy `.env.example` to `.env` and add at least one token to run a sync. Override host ports
with `APP_PORT` / `MYSQL_PORT` if they are already in use.

```bash
# Trigger an incremental sync (runs in FastAPI BackgroundTasks)
curl -X POST http://localhost:8000/sync/github/issues
curl -X POST http://localhost:8000/sync/stripe/charges
curl -X POST http://localhost:8000/sync/hubspot/contacts

# Inspect checkpoints / rows / status
curl http://localhost:8000/sync/status
curl http://localhost:8000/sync/status/github/issues

# Discover connectors and streams
curl http://localhost:8000/connectors
```

### Local development

```bash
python -m venv .venv
.venv\Scripts\activate           # Windows
pip install -r requirements.txt
pytest

# Run the app without Docker (MySQL must be reachable, or point at SQLite)
set DATABASE_URL=sqlite:///local.db
uvicorn app.main:app --reload
```

## How a sync works

`BaseConnector.run_sync(stream)` is the template method every connector inherits:

1. Read the last high-water mark from `_etl_sync_state`.
2. Fetch pages using the connector's auth + pagination scheme.
3. Normalize each record: flatten nested objects and split arrays of objects into child tables.
4. Upsert the batch with the loader.
5. Advance the in-memory cursor; checkpoint row counts after every page.
6. Persist the new high-water mark **only after the whole stream finishes**.

The high-water mark is intentionally not advanced mid-pagination. If a run fails halfway,
the next run re-fetches from the last *committed* cursor. `ON DUPLICATE KEY UPDATE` makes
the re-fetch safe (at-least-once delivery, idempotent writes).

### Connector nuances

| Source | Auth | Pagination | Incremental filter |
| --- | --- | --- | --- |
| GitHub | `Authorization: Bearer <PAT>` | RFC 5988 `Link` header (`rel="next"`) | `?since=<ISO-8601>` on `updated_at` / commit date |
| Stripe | HTTP Basic (`API key` as username, blank password) | `starting_after=<last id>` + `has_more` | `created[gte]=<unix epoch>` |
| HubSpot | Bearer / private-app token | `paging.next.after` in JSON body | Search `hs_lastmodifieddate` `GT <epoch ms>` |

### Normalization example

```json
{
  "id": 42,
  "title": "Bug",
  "user": {"login": "ada"},
  "labels": [{"id": 1, "name": "bug"}, {"id": 2, "name": "p1"}]
}
```

becomes:

`github_issues` → `id, title, user_login`

`github_issues_labels` → `github_issues_id, id, name` (parent/child foreign key)

### Loader guarantees

- Creates parent and child tables automatically (`CREATE TABLE IF NOT EXISTS`).
- Infers `BIGINT`, `BOOLEAN`, `DOUBLE`, `DATETIME` (ISO-8601 strings), `VARCHAR`, `TEXT`, `JSON`.
- Adds columns that appear in later batches with `ALTER TABLE ... ADD COLUMN`.
- Stores long strings (`commit_message`, issue bodies) as `TEXT`/`MEDIUMTEXT` and widens
  existing `VARCHAR` columns when a later batch contains a longer value.
- Uses composite primary keys for child tables (`<parent_table>_id` + child `id`), falling
  back to `_etl_row_index` when the array items have no `id` (e.g. commit parents).
- Batches `INSERT ... ON DUPLICATE KEY UPDATE` statements (SQLite fallback included for tests).

### Retry behaviour

`ResilientHttpClient` wraps httpx with Tenacity:

- Retries HTTP `429` and all `5xx` responses, plus transport/connection errors.
- Honours `Retry-After` (seconds or HTTP-date) when present.
- Otherwise uses exponential backoff (`2s → 4s → 8s …`, capped at `60s`) with jitter.
- Non-retryable `4xx` responses raise immediately (`httpx.HTTPStatusError`).

## API reference

| Method | Path | Description |
| --- | --- | --- |
| `POST` | `/sync/{connector}/{stream}` | Schedule a background sync; returns `202` |
| `GET` | `/sync/status` | All checkpoint rows |
| `GET` | `/sync/status/{connector}/{stream}` | One checkpoint row |
| `GET` | `/connectors` | Connectors, streams, and whether credentials are configured |
| `GET` | `/health` | Database liveness probe |

## Sample SQL

```sql
-- Cursor + freshness per stream
SELECT source_name, stream_name, last_cursor, status, rows_synced, last_synced_at
FROM _etl_sync_state
ORDER BY source_name, stream_name;

-- Parent / child join produced by the normalizer
SELECT i.id, i.title, i.user_login, l.name AS label
FROM github_issues i
JOIN github_issues_labels l ON l.github_issues_id = i.id
ORDER BY i.updated_at DESC;

-- Incremental slice for Stripe charges (epoch seconds)
SELECT id, amount, currency, created
FROM stripe_charges
WHERE created >= 1735689600
ORDER BY created DESC
LIMIT 20;

-- HubSpot properties are flattened with a `properties_` prefix
SELECT id, properties_email, properties_lifecyclestage, properties_hs_lastmodifieddate
FROM hubspot_contacts;
```

## Adding a fourth connector (< 30 minutes)

1. Create `app/connectors/<source>.py` subclassing `BaseConnector`.
2. Set `source_name` and `streams`.
3. Implement `authenticate`, `fetch_page`, `get_records`, `extract_next_page_token`,
   `get_primary_key`, and `get_record_cursor_value`.
4. Override `default_cursor` / `parse_cursor` / `format_cursor` if the cursor is not a string.
5. Register the class in `CONNECTOR_CLASSES` in `app/main.py` and add settings to `config.py`.

Retries, pagination looping, normalization, child-table splitting, upserts, and checkpointing
are inherited automatically.

## Tests

```bash
pytest
```

Covers nested flattening and child-table extraction, 429/5xx retry behaviour with `respx`,
`Retry-After` parsing, GitHub `Link` parsing, Stripe cursor pagination, SQLite-backed loader
idempotency/column evolution, and the full `run_sync` template method across pages.
