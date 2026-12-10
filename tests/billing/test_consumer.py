import uuid
from datetime import timedelta
from decimal import Decimal

import pytest
from sqlalchemy import func, select

from app.billing.models import BillingRecord, BillingStatus, ProcessedEvent
from app.billing.service import calculate_amount, create_billing_record
from app.contracts.events import VisitCompleted
from app.db import SessionFactory
from tests.conftest import VISIT_START


async def test_duplicate_event_creates_single_billing_record() -> None:
    event = VisitCompleted(
        event_id=uuid.uuid4(),
        visit_id=uuid.uuid4(),
        rate=Decimal("30.00"),
        start_date_time=VISIT_START,
        end_date_time=VISIT_START + timedelta(hours=1),
    )
    delivered = VisitCompleted.model_validate(event.model_dump(mode="json"))

    for _ in range(2):
        async with SessionFactory() as session:
            await create_billing_record(session, delivered)

    async with SessionFactory() as session:
        [record] = (await session.scalars(select(BillingRecord))).all()
        processed = await session.scalar(select(func.count()).select_from(ProcessedEvent))
    assert record.visit_id == event.visit_id
    assert record.amount == Decimal("30.00")
    assert record.status == BillingStatus.CREATED
    assert processed == 1


@pytest.mark.parametrize(
    ("rate", "duration", "amount"),
    [
        (Decimal("30.00"), timedelta(hours=1, minutes=20), Decimal("40.00")),
        (Decimal("25.00"), timedelta(minutes=61), Decimal("25.42")),
        (Decimal("10.00"), timedelta(minutes=10), Decimal("1.67")),
    ],
)
def test_calculate_amount(rate: Decimal, duration: timedelta, amount: Decimal) -> None:
    assert calculate_amount(rate, VISIT_START, VISIT_START + duration) == amount
