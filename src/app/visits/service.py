from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from app.broker import VISIT_COMPLETED_ROUTING_KEY
from app.contracts.events import VisitCompleted
from app.visits.exceptions import VisitNotCompletable, VisitNotFound
from app.visits.models import OutboxEvent, Visit, VisitStatus

COMPLETABLE_STATUSES = frozenset({VisitStatus.SCHEDULED, VisitStatus.IN_PROGRESS})


async def complete_visit(session: AsyncSession, visit_id: UUID) -> Visit:
    async with session.begin():
        # The row lock serializes concurrent completes: the second one waits, then sees Completed.
        visit = await session.get(Visit, visit_id, with_for_update=True)
        if visit is None:
            raise VisitNotFound(visit_id)
        if visit.status not in COMPLETABLE_STATUSES:
            raise VisitNotCompletable(visit.status)

        visit.status = VisitStatus.COMPLETED
        event = VisitCompleted(
            event_id=uuid4(),
            visit_id=visit.id,
            rate=visit.rate,
            start_date_time=visit.start_date_time,
            end_date_time=visit.end_date_time,
        )
        session.add(
            OutboxEvent(
                id=event.event_id,
                event_type=VISIT_COMPLETED_ROUTING_KEY,
                payload=event.model_dump(mode="json"),
            )
        )
    return visit
