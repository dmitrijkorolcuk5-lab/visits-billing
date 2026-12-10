from datetime import datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.billing.models import BillingRecord, BillingStatus, ProcessedEvent
from app.contracts.events import VisitCompleted

SECONDS_PER_HOUR = 3600


def calculate_amount(rate: Decimal, start: datetime, end: datetime) -> Decimal:
    seconds = (end - start) // timedelta(seconds=1)
    return (rate * seconds / SECONDS_PER_HOUR).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


async def create_billing_record(session: AsyncSession, event: VisitCompleted) -> None:
    async with session.begin():
        is_new_event = await session.scalar(
            insert(ProcessedEvent)
            .values(event_id=event.event_id)
            .on_conflict_do_nothing()
            .returning(ProcessedEvent.event_id)
        )
        if is_new_event is None:
            return
        session.add(
            BillingRecord(
                visit_id=event.visit_id,
                amount=calculate_amount(event.rate, event.start_date_time, event.end_date_time),
                status=BillingStatus.CREATED,
            )
        )
