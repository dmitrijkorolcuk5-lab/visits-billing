import pytest
from sqlalchemy import select

from app.db import SessionFactory
from app.visits.models import OutboxEvent, VisitStatus
from app.visits.relay import publish_pending
from app.visits.service import complete_visit
from tests.conftest import MakeVisit


async def broker_down(event: OutboxEvent) -> None:
    raise ConnectionError("broker unavailable")


async def stored_event() -> OutboxEvent:
    async with SessionFactory() as session:
        return (await session.scalars(select(OutboxEvent))).one()


async def test_failed_publish_keeps_event_for_retry(make_visit: MakeVisit) -> None:
    visit = await make_visit(VisitStatus.SCHEDULED)
    async with SessionFactory() as session:
        await complete_visit(session, visit.id)

    with pytest.raises(ConnectionError):
        await publish_pending(SessionFactory, broker_down)
    assert (await stored_event()).published_at is None

    published: list[OutboxEvent] = []

    async def broker_up(event: OutboxEvent) -> None:
        published.append(event)

    assert await publish_pending(SessionFactory, broker_up) == 1
    event = await stored_event()
    assert [(p.id, p.payload) for p in published] == [(event.id, event.payload)]
    assert event.published_at is not None

    assert await publish_pending(SessionFactory, broker_up) == 0
    assert len(published) == 1
