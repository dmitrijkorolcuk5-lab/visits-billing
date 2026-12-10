import uuid
from collections.abc import AsyncIterator

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import NullPool, select, text
from sqlalchemy.ext.asyncio import create_async_engine

from app.config import settings
from app.contracts.events import VisitCompleted
from app.db import SessionFactory
from app.main import app
from app.visits.models import OutboxEvent, Visit, VisitStatus
from tests.conftest import MakeVisit


@pytest.fixture
async def client() -> AsyncIterator[AsyncClient]:
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        yield client


async def outbox_events() -> list[OutboxEvent]:
    async with SessionFactory() as session:
        return list(await session.scalars(select(OutboxEvent)))


@pytest.mark.parametrize("status", [VisitStatus.SCHEDULED, VisitStatus.IN_PROGRESS])
async def test_complete_visit_writes_outbox_event(
    client: AsyncClient, make_visit: MakeVisit, status: VisitStatus
) -> None:
    visit = await make_visit(status)

    response = await client.post(f"/api/visits/{visit.id}/complete")

    assert response.status_code == 200
    assert response.json() == {"id": str(visit.id), "status": "Completed"}
    [event] = await outbox_events()
    assert event.event_type == "visit.completed"
    assert event.payload["rate"] == "30.00"
    payload = VisitCompleted.model_validate(event.payload)
    assert payload.event_id == event.id
    assert payload.visit_id == visit.id
    assert payload.rate == visit.rate
    assert payload.start_date_time == visit.start_date_time
    assert payload.end_date_time == visit.end_date_time


@pytest.mark.parametrize(
    "status", [VisitStatus.COMPLETED, VisitStatus.CANCELED, VisitStatus.MISSED]
)
async def test_complete_visit_rejects_final_statuses(
    client: AsyncClient, make_visit: MakeVisit, status: VisitStatus
) -> None:
    visit = await make_visit(status)

    response = await client.post(f"/api/visits/{visit.id}/complete")

    assert response.status_code == 409
    assert await outbox_events() == []
    async with SessionFactory() as session:
        stored = await session.get(Visit, visit.id)
    assert stored is not None
    assert stored.status == status


async def test_complete_visit_after_database_restart(
    client: AsyncClient, make_visit: MakeVisit
) -> None:
    visit = await make_visit(VisitStatus.SCHEDULED)
    admin_engine = create_async_engine(settings.database_url, poolclass=NullPool)
    async with admin_engine.connect() as connection:
        await connection.execute(
            text(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
                " WHERE datname = current_database() AND pid <> pg_backend_pid()"
            )
        )
    await admin_engine.dispose()

    response = await client.post(f"/api/visits/{visit.id}/complete")

    assert response.status_code == 200


async def test_complete_unknown_visit_returns_404(client: AsyncClient) -> None:
    response = await client.post(f"/api/visits/{uuid.uuid4()}/complete")

    assert response.status_code == 404
