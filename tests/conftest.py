import os

os.environ["DATABASE_URL"] = os.environ.get(
    "TEST_DATABASE_URL",
    "postgresql+asyncpg://postgres:postgres@localhost:5432/visits_billing_test",
)

from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import text

from app.db import SessionFactory
from app.visits.models import Visit, VisitStatus

VISIT_START = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)

type MakeVisit = Callable[..., Awaitable[Visit]]


@pytest.fixture(scope="session", autouse=True)
def migrated_database() -> None:
    command.upgrade(Config("alembic.ini"), "head")


@pytest.fixture(autouse=True)
async def clean_tables() -> AsyncIterator[None]:
    yield
    async with SessionFactory() as session, session.begin():
        await session.execute(
            text(
                "TRUNCATE visits.visits, visits.outbox,"
                " billing.billing_records, billing.processed_events"
            )
        )


@pytest.fixture
def make_visit() -> MakeVisit:
    async def make(
        status: VisitStatus,
        rate: Decimal = Decimal("30.00"),
        duration: timedelta = timedelta(hours=1),
    ) -> Visit:
        visit = Visit(
            start_date_time=VISIT_START,
            end_date_time=VISIT_START + duration,
            description="Home care visit",
            rate=rate,
            status=status,
        )
        async with SessionFactory() as session, session.begin():
            session.add(visit)
        return visit

    return make
