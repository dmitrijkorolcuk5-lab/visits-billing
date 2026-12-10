# Visits & Billing

A modular monolith with two modules — **Visits** and **Billing** — and one business operation:
`POST /api/visits/{id}/complete`. Completing a visit produces exactly one billing record, even if
RabbitMQ is down or events / requests are duplicated.

Stack: Python 3.12, FastAPI, PostgreSQL, SQLAlchemy 2 (async), Alembic, RabbitMQ + FastStream,
Docker Compose, uv.

## Run

```bash
docker compose up -d --build
docker compose exec api python -m scripts.seed      # one visit per status, prints ids
curl -X POST localhost:8000/api/visits/<scheduled-visit-id>/complete
docker compose exec postgres psql -U postgres -d visits_billing -c "select * from billing.billing_records"
```

- `200 {"id": ..., "status": "Completed"}` — visit was `Scheduled` or `In Progress`.
- `409` — visit is already `Completed`, `Canceled` or `Missed`.
- `404` — unknown visit; `422` — malformed id.

Read-only endpoints for manual checks (also in Swagger):

- `GET /api/visits` — all visits with their statuses.
- `GET /api/billing/records?visit_id=<id>` — billing records, optionally for one visit.

RabbitMQ management UI: http://localhost:15672 (guest / guest). API docs: http://localhost:8000/docs.

### Broker-down demo

```bash
docker compose stop rabbitmq
curl -X POST localhost:8000/api/visits/<in-progress-visit-id>/complete   # still 200
docker compose logs -f outbox-relay                                      # publish errors, retrying
docker compose start rabbitmq                                            # billing record appears, nothing restarted
```

### Tests

```bash
docker compose up -d postgres     # creates visits_billing_test as well
uv run pytest
```

Tests run against real PostgreSQL. They cover: complete statuses / 404 / 409, two concurrent
completes on one visit, relay retry after a failed publish, duplicate event delivery, amount
calculation.

## Layout

```
src/app/
  main.py, config.py, db.py      shared infrastructure
  broker.py                      RabbitBroker factory, exchange / queue / routing key
  contracts/events.py            VisitCompleted — the only thing shared between modules
  visits/                        Visit, outbox, complete operation, API, outbox relay
  billing/                       BillingRecord, inbox, amount calculation, consumer
migrations/                      Alembic (schemas visits and billing)
scripts/seed.py
tests/
```

Processes (one image): `api` (uvicorn), `outbox-relay` (`python -m app.visits.relay`),
`billing-consumer` (`python -m app.billing.consumer`), `migrate` (one-shot `alembic upgrade head`).

## How the guarantees are met

```
POST /complete ─┐ one transaction
                ├─ SELECT visit FOR UPDATE, check status, set Completed
                └─ INSERT visits.outbox (VisitCompleted)
outbox-relay ──── polls unpublished rows (FOR UPDATE SKIP LOCKED) ─► exchange "visits"
                  publisher confirms + mandatory; marks published_at only after confirm
billing-consumer ◄ queue "billing.visit_completed"
                  one transaction: INSERT processed_events (event_id) ON CONFLICT DO NOTHING
                                   + INSERT billing_records; ack after commit
```

**A completed visit always gets a billing record, even if the broker is down.** The status
change and the event are written in the same DB transaction (transactional outbox), so the API
never talks to RabbitMQ. The relay retries every second until the broker confirms the publish.
It connects and declares the exchange inside its retry loop, so a broker that is down at startup
is just another retry. Publishing is `mandatory` with `on_return_raises`: if no queue is bound yet
(Billing has not started), the broker returns the message, the relay treats it as a failed
publish and keeps the event in the outbox instead of losing it. The consumer acks only after its
DB commit and requeues on error (`NACK_ON_ERROR`). Queue and messages are durable / persistent.
All app services have `restart: unless-stopped`, so an unexpected crash does not stop the flow.

**A visit never gets two billing records.**
- Two concurrent completes: the row lock (`SELECT ... FOR UPDATE`) serializes them. The second
  waits, sees `Completed` and gets `409`, so only one event per visit is ever created.
- Duplicate delivery: delivery is at-least-once (a relay crash between publish and commit, or a
  failure mid-batch, re-sends events). Billing keeps an inbox table `processed_events` keyed by
  event id; a redelivered event is a no-op.
- As a last line of defense, a partial unique index allows only one `Created` record per visit.
  The inbox is still needed: once a record is `Reversed`, the index alone would let a redelivered
  event create a new one.

**Modules don't touch each other's tables.** Separate schemas `visits` / `billing`, no
cross-schema foreign keys, no imports between `app.visits` and `app.billing`. Billing gets
everything it needs to compute the amount (`rate`, start, end) from the event.

## Decisions and trade-offs

- **Polling relay instead of publish-after-commit or LISTEN/NOTIFY.** One publishing path, easy
  to reason about and test. Cost: up to ~1 s latency and a cheap periodic indexed query. Several
  relay instances can run in parallel thanks to `SKIP LOCKED`.
- **Visit becomes `Completed` immediately**, billing follows asynchronously (eventual
  consistency). The task's status list has no intermediate state, and the outbox guarantees the
  billing record will follow.
- **Amount is calculated in Billing**: `rate × duration in hours`, whole seconds, rounded to
  cents `ROUND_HALF_UP`. `rate` travels as a string in JSON, so no float precision is lost.
- **Batch is one transaction**: a failure mid-batch re-sends the already published events of
  that batch. Acceptable because the consumer is idempotent; keeps the relay trivial.
- **One Alembic history for both schemas** — pragmatic for a monolith; could be split per module
  if they were ever extracted.
- **Relay owns the exchange declaration** (FastStream's `publish` does not declare exchanges);
  Billing declares and binds its own queue.

Verified by hand against the running stack: broker stopped while completing visits, consumer
stopped, relay started before any queue existed (`NO_ROUTE` → event kept → delivered after the
consumer started), exchange deleted at runtime (aio-pika's robust channel re-declares it).

## What's left / how I would approach it

- **Poison messages / DLQ.** A message that always fails is requeued forever. Add a dead-letter
  exchange with a retry limit (quorum queue `x-delivery-limit`) and alerting.
- **Outbox cleanup.** Published rows accumulate; delete or archive rows older than N days.
- **Reversal.** The `Reversed` status exists in the model but no operation uses it.
- **Observability.** Metrics for outbox lag (oldest unpublished row), publish failures, consumer
  errors; health endpoints for relay and consumer.
- **Visit create/update endpoints, pagination** — out of scope, visits come from the seed script.
