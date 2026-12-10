# Visits & Billing — Design

## Intent

Senior backend test task. A modular monolith with two modules, **Visits** and **Billing**, and one
business operation: `POST /api/visits/{id}/complete`. The point of the task is not the CRUD but
the delivery guarantees between modules, which will be discussed at the interview:

1. A completed visit always gets a billing record, even if the message broker is down.
2. A visit never gets two billing records — not on duplicate event delivery, not on two
   concurrent complete requests.
3. Modules never read or write each other's tables; they talk only through events.
4. Events that could not be published are published later without manual intervention.

Time budget ~4 hours. Whatever is not done goes into the README as "what's left and how".

## Goals

- The complete operation with the four guarantees above, runnable via `docker compose up`.
- Tests only for real logic and the guarantees (concurrency, idempotency, retry, amount).
- README explaining the decisions and trade-offs.

## Non-goals

- Visit create/update endpoints, auth, pagination, filtering beyond `visit_id`. Visits are created
  by a seed script. Two read-only endpoints exist only for manual checks via Swagger:
  `GET /api/visits` (Visits module) and `GET /api/billing/records?visit_id=` (Billing module),
  each reading only its own schema.
- Billing reversal operation (the `Reversed` status exists in the model, no operation uses it).
- Outbox cleanup / archiving, dead-letter queue, metrics, tracing.
- Linters / type checkers.

## Anti-goals

- Billing reading `visits.*` tables (or Visits reading `billing.*`) in any form, including joins
  "just for the amount".
- Guarantees that rely on "the broker is usually up" or on a manual re-publish script.
- Over-engineering: no generic event bus, no repository/service-layer abstractions, no plugin
  points.

## Constraints

- Python 3.12, FastAPI, PostgreSQL, SQLAlchemy 2 async (asyncpg), Alembic, RabbitMQ via
  FastStream, Docker Compose, `uv`.
- Project rules in `CLAUDE.md` (KISS, no defensive noise, frozen dataclasses internally,
  pydantic only at I/O boundaries, `StrEnum` for fixed value sets).

## Approaches considered

How events get from Visits to RabbitMQ:

- **A. Transactional outbox + polling relay worker — chosen.** The complete transaction writes
  the event into `visits.outbox`; a separate worker polls unpublished rows and publishes them.
  One publishing path, API independent of the broker, trivially retries. Cost: up to ~1 s delay
  and a cheap periodic query.
- B. Publish right after commit + relay as fallback. Lower latency, but two publishing paths and
  more duplicates; complexity not justified here.
- C. LISTEN/NOTIFY instead of polling. Notifications are lost while the worker is down, so polling
  is needed anyway — B's complexity without its benefit.

## Design

### Layout

```
visit-billing/
├── docker-compose.yml          postgres (+ inline config creating the test DB), rabbitmq,
│                               migrate, api, relay, consumer
├── Dockerfile                  one image, different start commands
├── pyproject.toml              src layout, package installed by uv
├── alembic.ini
├── migrations/versions/        one history; first migration creates schemas visits and billing
├── scripts/seed.py             creates visits in every status, prints their ids
├── README.md
├── src/app/
│   ├── main.py                 FastAPI app, includes visits router
│   ├── config.py               pydantic-settings: DATABASE_URL, RABBIT_URL
│   ├── db.py                   DeclarativeBase, async engine, session factory, session dependency
│   ├── broker.py               RabbitBroker factory, exchange / queue / routing key names
│   ├── contracts/
│   │   └── events.py           VisitCompleted — the only thing shared between modules
│   ├── visits/
│   │   ├── models.py           VisitStatus, Visit, OutboxEvent (schema "visits")
│   │   ├── exceptions.py       VisitNotFound, VisitNotCompletable
│   │   ├── service.py          complete_visit: lock + update status + insert outbox
│   │   ├── api.py              POST /api/visits/{id}/complete
│   │   └── relay.py            outbox -> RabbitMQ loop, python -m app.visits.relay
│   └── billing/
│       ├── models.py           BillingStatus, BillingRecord, ProcessedEvent (schema "billing")
│       ├── service.py          calculate_amount, create_billing_record: inbox + insert
│       └── consumer.py         FastStream subscriber, python -m app.billing.consumer
└── tests/
    ├── conftest.py             test DB, migrations applied once, TRUNCATE between tests
    ├── visits/
    │   ├── test_complete.py    statuses, 404 / 409 through the HTTP API
    │   ├── test_concurrency.py two concurrent completes
    │   └── test_relay.py       broker down -> event stays, later published
    └── billing/
        └── test_consumer.py    duplicate delivery -> one record; amount calculation
```

Modules import only `app.contracts`, `app.broker` and shared infra (`config`, `db`), never each
other.

### Data model

All timestamps `timestamptz`, ids `UUID`. No foreign keys across schemas.

`visits.visits`
- `id`, `start_date_time`, `end_date_time`, `description`, `rate numeric(10,2)` (per hour),
  `status` — `VisitStatus`: `Scheduled`, `In Progress`, `Completed`, `Canceled`, `Missed`.

`visits.outbox`
- `id` (= event id), `event_type` (used as routing key, e.g. `visit.completed`),
  `payload jsonb`, `created_at`, `published_at NULL`.
- Partial index on `created_at WHERE published_at IS NULL`.

`billing.billing_records`
- `id`, `visit_id`, `amount numeric(12,2)`, `status` — `BillingStatus`: `Created`, `Reversed`,
  `created_at`.
- Partial unique index on `visit_id WHERE status = 'Created'` — "only one active billing record
  per visit" enforced by the DB.

`billing.processed_events`
- `event_id` PK, `processed_at`. Inbox for de-duplication: a redelivered event must be a no-op
  even if the visit's record was later reversed, which the unique index alone wouldn't cover.

### Complete visit

`POST /api/visits/{id}/complete`, one DB transaction:

1. `SELECT ... FOR UPDATE` the visit. Missing → `404`.
2. Status must be `Scheduled` or `In Progress`, otherwise → `409` with the current status.
3. Set status `Completed`.
4. Insert `OutboxEvent` with a `VisitCompleted` payload.
5. Commit, respond `200 {"id", "status"}`.

Two concurrent requests: the second blocks on the row lock, then sees `Completed` and gets `409`.
Only one outbox event can ever exist per visit.

The visit becomes `Completed` immediately; billing follows asynchronously. This is consistent
with "after event processing the visit is completed and has a BillingRecord" and needs no
intermediate status (none exists in the task's status list).

### Event contract

`VisitCompleted` (pydantic): `event_id`, `visit_id`, `rate`, `start_date_time`,
`end_date_time`. Billing cannot read visit data, so everything needed for the amount travels in
the event.

RabbitMQ topology:
- Durable topic exchange `visits`; routing key `visit.completed`.
- Billing's durable queue `billing.visit_completed` bound to it (declared by the consumer).
- Messages persistent, `message_id = event_id`.

### Outbox relay

Separate process, loop:

1. Connect to the broker (FastStream `RabbitBroker`, robust connection, publisher confirms on,
   `mandatory=True` with `on_return_raises=True` — an unroutable message, e.g. queue not yet
   declared, counts as a failed publish rather than a silent drop).
2. In one transaction: select up to 100 unpublished rows ordered by `created_at`
   `FOR UPDATE SKIP LOCKED`, publish each, set `published_at`, commit.
   Connect and declaration of the `visits` exchange happen inside the retry loop on every
   iteration (cached after the first success): FastStream's `publish` does not declare
   exchanges, so the relay owns it, and RabbitMQ being down at startup is just another retry.
3. On a broker/connection error: log, roll back, sleep, retry. Rows stay unpublished.
   Any other exception crashes the process; compose `restart: unless-stopped` restarts it.
4. Sleep 1 s when the batch was not full.

Semantics are at-least-once: if publishing fails mid-batch, already-sent events of that batch get
re-sent next time. That is fine because the consumer is idempotent. `SKIP LOCKED` makes several
relay instances safe. Ordering is not guaranteed and not needed (one event per visit).

`publish_pending(session_factory, publish)` takes the publish function as a parameter — the seam
the retry test needs.

### Billing consumer

FastStream subscriber on `billing.visit_completed`, `AckPolicy.NACK_ON_ERROR` (ack after the
handler returns, requeue on error). Handler, one transaction:

1. `INSERT INTO processed_events ... ON CONFLICT DO NOTHING RETURNING event_id`. Nothing
   returned → duplicate, return (message acked).
2. Insert `BillingRecord(visit_id, amount, Created)`.
3. Commit → ack.

If the DB is down, the handler raises, the message is requeued and retried. If the unique index
is ever violated (should be impossible given the row lock), the error surfaces loudly instead of
being swallowed.

`amount = rate × duration_in_hours`, duration counted in whole seconds, rounded to 2 decimals
`ROUND_HALF_UP`. Pure function.

### Infrastructure

Docker Compose services:
- `postgres` (an inline compose `config` mounted into `docker-entrypoint-initdb.d` creates `visits_billing_test`), `rabbitmq` (with management UI).
- `migrate` — `alembic upgrade head`, runs once.
- `api` — uvicorn, after `migrate`.
- `outbox-relay` — after `migrate`; does not wait for RabbitMQ health, retrying is its job.
- `billing-consumer` — after `migrate` and healthy `rabbitmq`.
- `api`, `outbox-relay`, `billing-consumer` all `restart: unless-stopped`.

One image for all app services. Seed: `docker compose exec api python -m scripts.seed`.
Relay: `python -m app.visits.relay`; consumer: `python -m app.billing.consumer` (runs the
FastStream app via `asyncio.run`).

### Tests

Against the compose Postgres (`visits_billing_test`): Alembic migrations applied once per
session, `TRUNCATE` of all tables between tests. API tests via `httpx.AsyncClient` with
`ASGITransport` (no network).

- `tests/visits/test_complete.py`: completable statuses → `200` + one outbox event;
  non-completable statuses → `409`, no outbox event; unknown id → `404`.
- `tests/visits/test_concurrency.py`: two concurrent `complete_visit` calls on one visit →
  exactly one succeeds, one `VisitNotCompletable`, exactly one outbox event.
- `tests/visits/test_relay.py`: publish fails → event stays unpublished; next run with a working
  publish → published.
- `tests/billing/test_consumer.py`: same `VisitCompleted` handled twice → exactly one billing
  record; `calculate_amount` for a fractional duration (rounding).

### README

How to run, how to seed and call the endpoint, how to see the broker-down scenario
(`docker compose stop rabbitmq`, complete a visit, start it again, billing record appears),
decisions and trade-offs, what's left (DLQ / poison messages, outbox cleanup, reversal,
observability).

## Calls made by Claude (not discussed)

- `200 {"id","status"}` response; `404` / `409` errors.
- Amount computed in Billing, not in Visits; rounding rule above.
- Batch size 100, poll interval 1 s, requeue-on-error without DLQ.
- Separate one-shot `migrate` compose service, so api / relay / consumer never race on
  migrations.
- New dependencies beyond the stack: `pydantic-settings` (asked for), `httpx` (dev, API tests).
- One Alembic history for both schemas (pragmatic for a monolith; per-module histories are
  possible later).
- No validation that `end_date_time > start_date_time` — visits come only from the seed.
