# Visits & Billing Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Modular monolith where completing a visit reliably produces exactly one billing record
via transactional outbox -> RabbitMQ -> idempotent consumer.

**Architecture:** `POST /api/visits/{id}/complete` locks the visit row, sets `Completed` and
writes a `VisitCompleted` outbox row in one transaction. A relay worker polls the outbox and
publishes to RabbitMQ. A Billing consumer de-duplicates by event id (inbox table) and creates the
billing record in one transaction, acking only after commit.

**Tech Stack:** Python 3.12, FastAPI, SQLAlchemy 2 async + asyncpg, Alembic, PostgreSQL 17,
RabbitMQ 4 via FastStream 0.7, pydantic-settings, Docker Compose, uv, pytest + pytest-asyncio,
httpx.

**Spec:** `docs/superpowers/specs/2026-12-10-visits-billing-design.md`

## Global Constraints

- Rules in `CLAUDE.md` apply to every task (no defensive noise, no restating comments, `StrEnum`
  for fixed value sets, pydantic only at I/O boundaries, no `# type: ignore`).
- Modules never import each other. Visits and Billing may import only `app.contracts`,
  `app.broker`, `app.config`, `app.db`.
- DB schemas `visits` and `billing`; no cross-schema foreign keys.
- All timestamps `timestamptz` (timezone-aware `datetime`), all ids `UUID`.
- Visit statuses (stored as these values): `Scheduled`, `In Progress`, `Completed`, `Canceled`,
  `Missed`. Completable from `Scheduled` and `In Progress` only.
- Billing statuses (stored as these values): `Created`, `Reversed`.
- `rate numeric(10,2)`, `amount numeric(12,2)`.
- Exchange `visits` (topic, durable); routing key `visit.completed`; queue
  `billing.visit_completed` (durable).
- Relay: batch 100, poll interval 1 s.
- Tests only for logic and guarantees; run with `docker compose up -d postgres` then
  `uv run pytest`. No linters.
- No git until Task 5 (user asked to init the repo at the end), so tasks end with a test run,
  not a commit.

## Review Focus

Failure modes no automated test covers; Task 5 verifies them by hand against the running stack:

1. Relay starts before the consumer has declared its queue -> publish is returned as unroutable
   -> event must stay unpublished and go out once the queue exists (not be silently dropped).
   The exchange itself is always declared by the relay, so "exchange missing" is not a separate
   case. Verified against live RabbitMQ in Task 3 Step 5, re-checked in compose in Task 5.
2. RabbitMQ stopped while visits are completed -> API keeps returning 200, events pile up in the
   outbox, after `docker compose start rabbitmq` billing records appear without any manual step.
3. Billing consumer down while events are published -> messages wait in the durable queue and
   are processed after it starts.
4. `rate` survives the JSON round trip exactly (Decimal serialized as string, not float) — pinned
   by a test in Task 4.
5. Malformed visit id in the URL -> FastAPI `422`, not `500` (built-in, checked by hand).

---

### Task 1: Project foundation — config, DB, models, migration, test harness

**Files:**
- Delete: `app/` (old scaffold), `scripts/__init__.py`, empty `tests/`, `docker/` if empty
- Modify: `pyproject.toml`
- Create: `src/app/__init__.py`, `src/app/config.py`, `src/app/db.py`,
  `src/app/contracts/__init__.py`, `src/app/contracts/events.py`,
  `src/app/visits/__init__.py`, `src/app/visits/models.py`,
  `src/app/billing/__init__.py`, `src/app/billing/models.py`,
  `alembic.ini`, `migrations/env.py`, `migrations/script.py.mako`,
  `migrations/versions/0001_initial.py`,
  `docker/postgres-init.sql`, `docker-compose.yml` (postgres + rabbitmq only for now),
  `tests/__init__.py`, `tests/conftest.py`, `tests/visits/__init__.py`, `tests/billing/__init__.py`

**Interfaces:**
- Produces:
  - `app.config.settings: Settings` with `database_url: str`
    (default `postgresql+asyncpg://postgres:postgres@localhost:5432/visits_billing`) and
    `rabbit_url: str` (default `amqp://guest:guest@localhost:5672/`), read from env
    `DATABASE_URL`, `RABBIT_URL`.
  - `app.db.Base` (DeclarativeBase), `app.db.engine`, `app.db.SessionFactory:
    async_sessionmaker[AsyncSession]` (`expire_on_commit=False`),
    `app.db.get_session() -> AsyncIterator[AsyncSession]`.
  - `app.contracts.events.VisitCompleted` (pydantic, frozen): `event_id: UUID`,
    `visit_id: UUID`, `rate: Decimal`, `start_date_time: datetime`, `end_date_time: datetime`.
  - `app.visits.models.VisitStatus` (StrEnum), `Visit` (`id`, `start_date_time`,
    `end_date_time`, `description`, `rate`, `status`), `OutboxEvent` (`id`, `event_type: str`,
    `payload: dict[str, object]` JSONB, `created_at` server default now, `published_at: datetime
    | None`), partial index `ix_outbox_unpublished` on `created_at WHERE published_at IS NULL`.
  - `app.billing.models.BillingStatus` (StrEnum), `BillingRecord` (`id`, `visit_id`, `amount`,
    `status`, `created_at`), unique partial index `uq_billing_records_active_visit` on
    `visit_id WHERE status = 'Created'`; `ProcessedEvent` (`event_id` PK, `processed_at`).
  - Test fixtures in `tests/conftest.py`: `make_visit(status: VisitStatus, rate=Decimal("30.00"),
    duration=timedelta(hours=1)) -> Visit` (inserts and returns a visit), autouse truncation.

- [ ] **Step 1: Clean up old scaffold, switch to src layout**

Remove the old `app/` tree and empty dirs. In `pyproject.toml` add a `hatchling` build backend
with `packages = ["src/app"]`, add dependency `pydantic-settings`, dev dependency `httpx`, and
pytest config:

```toml
[tool.pytest.ini_options]
asyncio_mode = "auto"
asyncio_default_fixture_loop_scope = "session"
asyncio_default_test_loop_scope = "session"
```

Session loop scope is required: `app.db.engine` is module-level, and asyncpg pooled connections
are bound to the loop that created them.

Run: `uv sync` — Expected: installs project `visits-billing` in editable mode, no errors.

- [ ] **Step 2: Write config, db, contracts, models** as in Interfaces.

Enums are stored as values in varchar: `Enum(VisitStatus, native_enum=False, length=20,
values_callable=lambda e: [m.value for m in e])` (same for `BillingStatus`). Each model sets
`__table_args__` with its schema.

- [ ] **Step 3: Compose for local infra + test DB**

`docker-compose.yml` services `postgres` (`postgres:17`, db `visits_billing`, user/password
`postgres`, port 5432, healthcheck `pg_isready`, mounts `docker/postgres-init.sql` into
`/docker-entrypoint-initdb.d/`) and `rabbitmq` (`rabbitmq:4-management`, ports 5672 and 15672,
healthcheck `rabbitmq-diagnostics -q ping`). `postgres-init.sql`:
`CREATE DATABASE visits_billing_test;`

Run: `docker compose up -d postgres rabbitmq` — Expected: both healthy.

- [ ] **Step 4: Alembic with async env**

`alembic init -t async migrations`, move `alembic.ini` script location to `migrations`.
`env.py` takes the URL from `app.config.settings.database_url`, `target_metadata = Base.metadata`
after importing both model modules, `include_schemas=True`. Autogenerate the initial migration,
rename to `0001_initial.py`, add `CREATE SCHEMA visits` / `CREATE SCHEMA billing` at the top of
`upgrade()` and the drops at the end of `downgrade()`. Check the partial indexes came through
with their `postgresql_where`.

Run: `uv run alembic upgrade head` — Expected: tables `visits.visits`, `visits.outbox`,
`billing.billing_records`, `billing.processed_events` exist
(`docker compose exec postgres psql -U postgres -d visits_billing -c '\dt visits.*'`).

- [ ] **Step 5: Test harness**

`tests/conftest.py`: before any `app` import, set
`os.environ["DATABASE_URL"]` to the `visits_billing_test` URL (keep an env override
`TEST_DATABASE_URL`). Session-scoped sync fixture runs
`alembic.command.upgrade(Config("alembic.ini"), "head")`. Autouse async fixture truncates
`visits.visits, visits.outbox, billing.billing_records, billing.processed_events` after each
test. `make_visit` fixture as in Interfaces, start time `2026-01-01 10:00 UTC`.

Run: `uv run pytest` — Expected: `no tests ran`, no errors (migrations applied to test DB).

---

### Task 2: Complete visit — service, API, concurrency

**Files:**
- Create: `src/app/visits/exceptions.py`, `src/app/visits/service.py`, `src/app/visits/api.py`,
  `src/app/main.py`
- Test: `tests/visits/test_complete.py`, `tests/visits/test_concurrency.py`

**Interfaces:**
- Consumes: `Visit`, `VisitStatus`, `OutboxEvent`, `VisitCompleted`, `SessionFactory`,
  `get_session`, `make_visit` (Task 1).
- Produces:
  - `app.visits.exceptions.VisitNotFound(visit_id: UUID)`,
    `VisitNotCompletable(status: VisitStatus)` with attribute `status`.
  - `app.visits.service.complete_visit(session: AsyncSession, visit_id: UUID) -> Visit` —
    opens its own transaction (`session.begin()`), `session.get(Visit, id, with_for_update=True)`,
    sets `Completed`, adds `OutboxEvent(id=event.event_id, event_type="visit.completed",
    payload=event.model_dump(mode="json"))`.
  - `app.main.app` (FastAPI) with `POST /api/visits/{visit_id}/complete` -> `200
    {"id": ..., "status": "Completed"}`, `404` on `VisitNotFound`, `409` on
    `VisitNotCompletable` with detail naming the current status.

- [ ] **Step 1: Write failing tests**

`tests/visits/test_complete.py` (httpx `AsyncClient(transport=ASGITransport(app=app),
base_url="http://test")`):
- `test_complete_visit_writes_outbox_event` — parametrized over `Scheduled`, `In Progress`:
  response `200`, body `{"id": str(visit.id), "status": "Completed"}`; exactly one
  `OutboxEvent`, `event_type == "visit.completed"`, `VisitCompleted.model_validate(payload)`
  has `visit_id == visit.id`, `rate == visit.rate`, matching start/end.
- `test_complete_visit_rejects_final_statuses` — parametrized over `Completed`, `Canceled`,
  `Missed`: `409`, zero outbox events, visit status unchanged.
- `test_complete_unknown_visit_returns_404` — random uuid -> `404`.

`tests/visits/test_concurrency.py`:
- `test_concurrent_completes_create_single_event` — one `Scheduled` visit, two separate
  sessions from `SessionFactory`, `asyncio.gather(complete_visit(s1, id), complete_visit(s2,
  id), return_exceptions=True)`: exactly one result is a `Visit`, exactly one is
  `VisitNotCompletable`; exactly one `OutboxEvent` row.

- [ ] **Step 2: Run** `uv run pytest tests/visits -v` — Expected: FAIL (import errors).

- [ ] **Step 3: Implement exceptions, service, api, main** per Interfaces.
`COMPLETABLE_STATUSES = frozenset({VisitStatus.SCHEDULED, VisitStatus.IN_PROGRESS})` in
`service.py`.

- [ ] **Step 4: Run** `uv run pytest tests/visits -v` — Expected: all PASS.

---

### Task 3: Outbox relay

**Files:**
- Create: `src/app/broker.py`, `src/app/visits/relay.py`
- Test: `tests/visits/test_relay.py`

**Interfaces:**
- Consumes: `OutboxEvent`, `SessionFactory`, `settings.rabbit_url`, `complete_visit` (to create
  events in the test).
- Produces:
  - `app.broker.VISITS_EXCHANGE: RabbitExchange("visits", type=ExchangeType.TOPIC,
    durable=True)`, `VISIT_COMPLETED_ROUTING_KEY = "visit.completed"`,
    `BILLING_VISIT_COMPLETED_QUEUE: RabbitQueue("billing.visit_completed", durable=True,
    routing_key=VISIT_COMPLETED_ROUTING_KEY)`,
    `create_broker() -> RabbitBroker` with `default_channel=Channel(on_return_raises=True)`
    (publisher confirms are on by default).
  - `app.visits.relay.publish_pending(session_factory: async_sessionmaker[AsyncSession],
    publish: Callable[[OutboxEvent], Awaitable[None]]) -> int` — one transaction: select up to
    `BATCH_SIZE = 100` rows `published_at IS NULL` ordered by `created_at`
    `with_for_update(skip_locked=True)`, `await publish(row)`, set `published_at = now(UTC)`;
    returns number published. Does not catch publish errors.
  - `app.visits.relay.run() -> None` — loop; each iteration, all inside one `try`:
    `await broker.connect()`, `await broker.declare_exchange(VISITS_EXCHANGE)` (FastStream's
    `publish` never declares the exchange — it passes `declare=False` — so the relay owns the
    exchange declaration; both calls are cached no-ops once done), then `publish_pending` with a
    publish function calling `broker.publish(row.payload, exchange=VISITS_EXCHANGE,
    routing_key=row.event_type, message_id=str(row.id), persist=True, mandatory=True,
    timeout=5)`. Catches only `(AMQPError, ChannelInvalidStateError, OSError, TimeoutError)`,
    logs with `logger.exception`, continues. RabbitMQ being down at startup therefore means
    "log and retry", never a crash. Sleeps `POLL_INTERVAL_SECONDS = 1.0` when fewer than
    `BATCH_SIZE` were published. Any other exception crashes the process on purpose;
    `restart: unless-stopped` in compose (Task 5) brings it back.
    `if __name__ == "__main__"`: `logging.basicConfig(level=INFO)` and `asyncio.run(run())`.

Replace `"visit.completed"` in `service.py` (Task 2) with `VISIT_COMPLETED_ROUTING_KEY`.

- [ ] **Step 1: Write failing test**

`tests/visits/test_relay.py`:
- `test_failed_publish_keeps_event_for_retry` — complete a visit (one outbox row).
  Call `publish_pending` with a publish that raises `ConnectionError`: `pytest.raises(ConnectionError)`;
  row still has `published_at is None`. Call again with a publish that appends to a list:
  returns `1`, list holds the row with the same `id` and `payload`, `published_at` is set.
  A third call returns `0` (nothing re-published).

- [ ] **Step 2: Run** `uv run pytest tests/visits/test_relay.py -v` — Expected: FAIL.

- [ ] **Step 3: Implement `broker.py` and `relay.py`** per Interfaces.

- [ ] **Step 4: Run** `uv run pytest -v` — Expected: all PASS.

- [ ] **Step 5: Verify failure modes against live RabbitMQ** (`docker compose up -d rabbitmq`,
fresh broker with no `billing.visit_completed` queue; local `uv run python -m app.visits.relay`
with one unpublished outbox row in the dev DB):
  - Unroutable: relay logs a `DeliveryError`/`PublishError` (from aiormq, subclasses of
    `AMQPError`, so caught), row stays `published_at IS NULL`. Declare and bind the queue by hand
    in the management UI (`localhost:15672`) -> next iteration publishes, row gets
    `published_at`, message sits in the queue. If FastStream does not raise on return, stop and
    fix here (e.g. check the confirmation frame) — do not defer to Task 5.
  - Broker down at start: `docker compose stop rabbitmq`, start the relay -> logs connection
    errors and keeps running; `docker compose start rabbitmq` -> it connects, declares the
    exchange and publishes without restart.
  - Exchange absent: after deleting exchange `visits` in the UI, relay re-creates it on the next
    run (restart relay to clear the declarer cache) — no 404 channel close.
  Record the exact exception classes seen in the README notes for Task 5.

---

### Task 4: Billing — amount, idempotent handler, consumer

**Files:**
- Create: `src/app/billing/service.py`, `src/app/billing/consumer.py`
- Test: `tests/billing/test_consumer.py`

**Interfaces:**
- Consumes: `BillingRecord`, `BillingStatus`, `ProcessedEvent`, `VisitCompleted`,
  `SessionFactory`, `create_broker`, `VISITS_EXCHANGE`, `BILLING_VISIT_COMPLETED_QUEUE`.
- Produces:
  - `app.billing.service.calculate_amount(rate: Decimal, start: datetime, end: datetime) ->
    Decimal` — duration in whole seconds (`(end - start) // timedelta(seconds=1)`),
    `rate * seconds / 3600`, quantized to `0.01` with `ROUND_HALF_UP`.
  - `app.billing.service.create_billing_record(session: AsyncSession, event: VisitCompleted)
    -> None` — own transaction; `insert(ProcessedEvent).on_conflict_do_nothing().returning(
    ProcessedEvent.event_id)`; nothing returned -> return; else insert `BillingRecord` with
    `status=Created`. A unique-index violation is not caught.
  - `app.billing.consumer`: `broker = create_broker()`, `app = FastStream(broker)`, subscriber
    on `(BILLING_VISIT_COMPLETED_QUEUE, VISITS_EXCHANGE, ack_policy=AckPolicy.NACK_ON_ERROR)`,
    handler `handle_visit_completed(event: VisitCompleted) -> None` opens a session from
    `SessionFactory` and calls `create_billing_record`. `if __name__ == "__main__":
    asyncio.run(app.run())`.

- [ ] **Step 1: Write failing tests**

`tests/billing/test_consumer.py`:
- `test_duplicate_event_creates_single_billing_record` — build `VisitCompleted` (rate `30.00`,
  1 h), round-trip it through `VisitCompleted.model_validate(event.model_dump(mode="json"))`
  (Review Focus 4), call `create_billing_record` twice with separate sessions: exactly one
  `BillingRecord`, `amount == Decimal("30.00")`, `status == Created`; one `ProcessedEvent`.
- `test_calculate_amount` — parametrized: `(Decimal("30.00"), 1h20m) -> Decimal("40.00")`,
  `(Decimal("25.00"), 61 min) -> Decimal("25.42")`, `(Decimal("10.00"), 10 min) ->
  Decimal("1.67")`.

- [ ] **Step 2: Run** `uv run pytest tests/billing -v` — Expected: FAIL.

- [ ] **Step 3: Implement `service.py` and `consumer.py`** per Interfaces.

- [ ] **Step 4: Run** `uv run pytest -v` — Expected: all PASS.

---

### Task 5: Docker, seed, README, end-to-end check, repository

**Files:**
- Create: `Dockerfile`, `.dockerignore`, `scripts/seed.py`, `README.md`, `.gitignore`
- Modify: `docker-compose.yml`

**Interfaces:**
- Consumes: everything above. Start commands: `alembic upgrade head`,
  `uvicorn app.main:app --host 0.0.0.0 --port 8000`, `python -m app.visits.relay`,
  `python -m app.billing.consumer`, `python -m scripts.seed`.

- [ ] **Step 1: Dockerfile** — `python:3.12-slim`, `uv` binary copied from
`ghcr.io/astral-sh/uv:0.13.1`, `uv sync --frozen --no-dev` (deps layer first, then project),
`PATH` includes `/app/.venv/bin`. `.dockerignore`: `.venv`, `.git`, `*.pdf`, `__pycache__`.

- [ ] **Step 2: Compose** — add `migrate` (one-shot, after healthy `postgres`), `api` (port
8000, after `migrate` completed successfully), `outbox-relay` (after `migrate`; no dependency on
RabbitMQ health), `billing-consumer` (after `migrate` and healthy `rabbitmq`).
`api`, `outbox-relay` and `billing-consumer` all get `restart: unless-stopped` — an unexpected
exception must not stop event publishing/processing until someone notices. App services get `DATABASE_URL`
(`postgresql+asyncpg://postgres:postgres@postgres:5432/visits_billing`) and `RABBIT_URL`
(`amqp://guest:guest@rabbitmq:5672/`).

- [ ] **Step 3: Seed** — `scripts/seed.py` inserts one visit per status (rate `30.00`,
1 h 20 min, timezone-aware UTC) via `SessionFactory` and prints `status  id` lines.

- [ ] **Step 4: End-to-end check by hand** (each must hold):
  - `docker compose up -d --build`, `docker compose exec api python -m scripts.seed`.
  - Complete the `Scheduled` visit with curl -> `200`; within ~2 s a row in
    `billing.billing_records` with amount `40.00`. Repeat the call -> `409`.
  - Malformed id -> `422`.
  - `docker compose stop rabbitmq`; complete the `In Progress` visit -> `200`; relay logs
    errors, outbox row unpublished. `docker compose start rabbitmq` -> billing record appears
    without restarting anything (Review Focus 2).
  - `docker compose stop billing-consumer`, complete another visit (re-seed), start it ->
    record appears (Review Focus 3).
  - Fresh stack with `rabbitmq` up but `billing-consumer` not started: complete a visit -> relay
    logs unroutable error, row stays unpublished; start consumer -> record appears
    (Review Focus 1; mechanism already verified in Task 3 Step 5, this confirms it in compose).
  - `docker compose kill -s SIGKILL outbox-relay` -> compose restarts it (restart policy).

- [ ] **Step 5: README** — how to run, seed, call the endpoint, run tests, the broker-down
demo; decisions (outbox + polling relay, row lock, inbox + partial unique index, at-least-once,
amount in Billing, one Alembic history, `on_return_raises`); what's left (DLQ / poison messages,
outbox cleanup, reversal, observability, per-module migrations).

- [ ] **Step 6: Final test run** `uv run pytest -v` — Expected: all PASS.

- [ ] **Step 7: Repository** — `.gitignore` (`.venv/`, `__pycache__/`, `*.pdf`, `.pytest_cache/`),
`git init`, `git add -A`, review `git status` (no PDF, no `.venv`), commit
`"Visits & Billing: outbox relay and idempotent billing consumer"`.
