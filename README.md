# runcloud-activity-service

The **Activity Service** of [RunCloud – AI Running Coach](https://github.com/BeFaster-MaliMedved/runcloud-infrastructure):
Garmin account connections, activity synchronization, imported and manual running activities, normalization and deduplication.

> **Status: Milestone 3 (activity import).** Garmin Connect Personal API adapter (each user's own
> key, encrypted at rest) and a demo/mock adapter; durable synchronization jobs run by a worker
> process (retries, backoff, crash recovery); normalization and deduplication; manual activities;
> `activity.*` events to Kafka via a transactional outbox. The Garmin adapter is tested against a
> stub of Garmin's **documented** API, and was **verified against the live API** on 2026-12-10
> with the opt-in test below (41 runs fetched, 40 normalized, 1 skipped as implausible).

## Tech

Python 3.12 · FastAPI · Uvicorn · Pydantic v2 · SQLAlchemy 2 · Alembic · psycopg 3 · httpx · cryptography (Fernet) · confluent-kafka · pytest · Ruff · uv

## Endpoints

| Method | Path | Purpose |
|---|---|---|
| GET | `/` | Service identification |
| GET | `/health/live` | Liveness: process is running (no dependency checks) |
| GET | `/health/ready` | Readiness: `200` if PostgreSQL is reachable, otherwise `503` |
| GET | `/docs` | OpenAPI UI (`/openapi.json` for the schema) |
| GET | `/v1/auth/whoami` | **Authenticated.** The caller's identity as verified by this service |
| GET | `/v1/activities` | **Authenticated.** Paginated, sortable, filterable list of the caller's runs |
| GET, PATCH, DELETE | `/v1/activities/{id}` | **Authenticated.** Details; edit/delete manual runs only (imported runs: 409) |
| POST | `/v1/activities/manual` | **Authenticated.** Record a run manually |
| GET, POST, DELETE | `/v1/connection` | **Authenticated.** Status / connect (Garmin key or demo scenario) / disconnect |
| POST | `/v1/sync` | **Authenticated.** Request a manual sync (rate limited; returns the active job if any) |
| GET | `/v1/sync/history`, `/v1/sync/{job_id}` | **Authenticated.** Sync jobs and their progress |
| POST | `/internal/v1/sync/scheduled` | **Internal** (`X-Internal-Token`, blocked at Kong). Queue scheduled syncs |

Full reference: [Activity Service API](https://github.com/BeFaster-MaliMedved/runcloud-infrastructure/blob/main/docs/api/activity-service.md);
design: [architecture](https://github.com/BeFaster-MaliMedved/runcloud-infrastructure/blob/main/docs/architecture/activity-service.md);
events: [activity events](https://github.com/BeFaster-MaliMedved/runcloud-infrastructure/blob/main/docs/events/activity-events.md).

Through the Kong gateway, every path is prefixed with **`/api/activities`**
(e.g. `http://localhost:8000/api/activities/health/ready`).

Errors use one JSON shape: `{"error": {"code", "message", "request_id", "details"?}}`.
Every response carries an `X-Request-ID` header (taken from the request if present).

## Authentication

Every endpoint except `/`, `/health/*` and the OpenAPI docs requires an access token issued by
Microsoft Entra External ID (`Authorization: Bearer <token>`). Tokens are validated in this
service with the shared `runcloud_auth` package: RS256 signature against the tenant's JWKS
(cached, key rotation handled), issuer from the tenant's OpenID Connect metadata, audience,
expiry/not-before, tenant (`tid`) and the `RunCloud.Access` delegated scope. The caller's
identity is `tid` + `oid` from the verified token, never from request bodies or headers.

| Status | Meaning |
|---|---|
| `401` | Missing, malformed, expired or otherwise invalid token (`WWW-Authenticate: Bearer error="invalid_token"`) |
| `403` | Valid token without the required scope (`error="insufficient_scope"`) |
| `503` | Signing keys unavailable (identity provider unreachable and no cached keys) |

`runcloud_auth/` is a **synchronized copy**: edit it only in
`runcloud-infrastructure/auth` and run `scripts/sync-auth.sh` there. Tests use a test-only
identity provider (`runcloud_auth.testing`) with in-memory keys; no Microsoft account is needed.

## Database

| Database | Role | Migrations |
|---|---|---|
| `activity_db` | `activity_app` | `alembic/` (this repository only) |

Tables (migration `0002`): `garmin_connections` (one per user, Fernet-encrypted credentials),
`running_activities` (unique `(user_key, source, external_id)` for deduplication),
`sync_jobs` (durable jobs, at most one active per connection), `outbox_events`.

## Processes

| Process | Command | Role |
|---|---|---|
| API | `uvicorn --factory app.main:create_app` (image default) | REST API; never runs syncs itself |
| Worker | `python -m app.worker` | Runs sync jobs (`SYNC_CONCURRENCY` threads, `FOR UPDATE SKIP LOCKED`, leases), recovers interrupted jobs, publishes the outbox to Kafka. Several replicas are safe. `--healthcheck` checks its heartbeat |
| CLI | `python -m app.cli trigger-scheduled-sync` | Queue scheduled syncs (same as the internal endpoint) |

## Data sources

| Provider | Adapter | Source label |
|---|---|---|
| `garmin_personal` | `app/providers/garmin_personal.py`: official Garmin Connect Personal API (key → 24 h token, activity search, type tree); bounded retries with backoff, honours `Retry-After` | `garmin` |
| `demo` | `app/providers/demo.py`: deterministic Garmin-shaped sample data with scenarios (normal, empty, expired credentials, rate limited, unavailable) | `demo` |

Garmin facts and terms: [Garmin API research](https://github.com/BeFaster-MaliMedved/runcloud-infrastructure/blob/main/docs/integrations/garmin-api-research.md).

The service can only connect to its own database; no other service can connect to it.

## Configuration

Environment variables (or a `.env` file, see [`.env.example`](.env.example)). Missing or invalid
values stop the service at startup with a message naming each variable.

| Variable | Required | Default | Description |
|---|---|---|---|
| `DATABASE_URL` | yes | – | `postgresql+psycopg://activity_app:<password>@<host>:5432/activity_db` |
| `APP_ENV` | no | `local` | `local`, `test`, `dev`, `prod` |
| `LOG_LEVEL` | no | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR` |
| `DB_CONNECT_TIMEOUT_SECONDS` | no | `3` | Connection timeout used by readiness checks |
| `UVICORN_ROOT_PATH` | no | empty | Read by Uvicorn: the gateway prefix (`/api/activities` in Compose), so `/docs` and OpenAPI links work behind Kong |
| `AUTH_TENANT_ID` | yes | – | Directory (tenant) ID of the Entra External ID tenant (`tid` claim) |
| `AUTH_OIDC_METADATA_URL` | yes | – | Tenant OpenID Connect metadata URL (HTTPS; HTTP only with `APP_ENV=test`) |
| `AUTH_AUDIENCE` | yes | – | Accepted `aud` value(s), comma-separated: the RunCloud API application (client) ID |
| `AUTH_REQUIRED_SCOPES` | no | `RunCloud.Access` | Delegated scope(s) every authenticated request must carry |
| `AUTH_JWKS_CACHE_SECONDS` | no | `3600` | Signing-key cache lifetime |
| `AUTH_HTTP_TIMEOUT_SECONDS` | no | `5` | Timeout for metadata/JWKS requests |
| `CREDENTIALS_ENCRYPTION_KEYS` | yes | – | Fernet key(s), comma-separated; the first encrypts, all decrypt (rotation) |
| `INTERNAL_SERVICE_TOKEN` | yes | – | Shared secret (≥ 32 chars) for `/internal` endpoints |
| `KAFKA_BOOTSTRAP_SERVERS` | no | `localhost:9094` | Worker: Kafka for the outbox publisher |
| `KAFKA_ACTIVITIES_TOPIC` | no | `runcloud.activities` | Topic for `activity.*` events |
| `ACTIVITY_PROVIDERS` | no | `garmin_personal,demo` | Data sources users may connect |
| `GARMIN_API_BASE_URL` | no | `https://personal.connectapi.garmin.com` | Must be `https://*.garmin.com`/`.cn` unless `APP_ENV=test` |
| `GARMIN_HTTP_TIMEOUT_SECONDS`, `GARMIN_MAX_RETRIES`, `GARMIN_PAGE_SIZE` | no | `15`, `3`, `100` | Garmin HTTP client |
| `SYNC_INITIAL_DAYS`, `SYNC_OVERLAP_DAYS`, `SYNC_MAX_RANGE_DAYS` | no | `30`, `3`, `90` | Sync ranges |
| `SYNC_CONCURRENCY`, `SYNC_MAX_RETRIES`, `SYNC_RETRY_BASE_SECONDS`, `SYNC_LEASE_SECONDS` | no | `2`, `3`, `30`, `300` | Worker job execution |
| `MANUAL_SYNC_MIN_INTERVAL_SECONDS` | no | `60` | Minimum time between manual syncs per user |
| `WORKER_POLL_SECONDS`, `OUTBOX_BATCH_SIZE` | no | `1.0`, `100` | Worker loop |
| `RUN_MIGRATIONS` | no | `false` | Container only: run `alembic upgrade head` before starting |

## Development

Requires [uv](https://docs.astral.sh/uv/) (it installs Python 3.12 automatically).

```bash
make install        # uv sync --frozen
make lint           # ruff check + format check
make test           # unit tests; DB tests run when TEST_DATABASE_URL is set
make run            # uvicorn with reload on http://localhost:8102 (needs DATABASE_URL)
make migrate        # alembic upgrade head
make docker-build   # build the image
```

To run the database tests locally, start the stack with `make up-dev` in
`runcloud-infrastructure` (this exposes PostgreSQL on `127.0.0.1:5432`), then:

```bash
TEST_DATABASE_URL=postgresql+psycopg://activity_app:<password from infrastructure .env>@localhost:5432/activity_db make test
```

The database tests truncate this service's tables and downgrade/re-apply migrations, so use a
development database only (a throwaway container works:
`docker run --rm -d -p 127.0.0.1:55432:5432 -e POSTGRES_USER=activity_app -e POSTGRES_PASSWORD=pw -e POSTGRES_DB=activity_test postgres:17`).

Opt-in test against the **real** Garmin Personal API (read-only, your own key, prints counts
only; never in CI):

```bash
RUNCLOUD_GARMIN_LIVE_TESTS=1 GARMIN_PERSONAL_API_KEY='<your key>' uv run pytest -m garmin_live -s
```

New migration: `uv run alembic revision -m "describe change"`.

## Running the whole stack

Use [runcloud-infrastructure](https://github.com/BeFaster-MaliMedved/runcloud-infrastructure),
which builds this repository from the sibling directory `../runcloud-activity-service`.

## CI

`.github/workflows/ci.yml` runs on pull requests and on pushes to `main`/`develop`:
Ruff lint and format check, pytest with a PostgreSQL service container, and a Docker build.
