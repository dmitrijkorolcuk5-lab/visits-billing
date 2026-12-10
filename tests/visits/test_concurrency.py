import asyncio

from sqlalchemy import func, select

from app.db import SessionFactory
from app.visits.exceptions import VisitNotCompletable
from app.visits.models import OutboxEvent, Visit, VisitStatus
from app.visits.service import complete_visit
from tests.conftest import MakeVisit


async def test_concurrent_completes_create_single_event(make_visit: MakeVisit) -> None:
    visit = await make_visit(VisitStatus.SCHEDULED)

    async with SessionFactory() as first, SessionFactory() as second:
        # Open both connections up front, otherwise the first complete finishes while the second
        # is still connecting and the requests never actually overlap.
        await asyncio.gather(first.connection(), second.connection())
        await asyncio.gather(first.commit(), second.commit())
        outcomes = await asyncio.gather(
            complete_visit(first, visit.id),
            complete_visit(second, visit.id),
            return_exceptions=True,
        )

    assert sum(isinstance(outcome, Visit) for outcome in outcomes) == 1
    assert sum(isinstance(outcome, VisitNotCompletable) for outcome in outcomes) == 1
    async with SessionFactory() as session:
        assert await session.scalar(select(func.count()).select_from(OutboxEvent)) == 1
