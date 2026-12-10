import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from app.db import SessionFactory
from app.visits.models import Visit, VisitStatus


async def seed() -> None:
    start = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    visits = [
        Visit(
            start_date_time=start,
            end_date_time=start + timedelta(hours=1, minutes=20),
            description=f"Seeded visit ({status})",
            rate=Decimal("30.00"),
            status=status,
        )
        for status in VisitStatus
    ]
    async with SessionFactory() as session, session.begin():
        session.add_all(visits)
    for visit in visits:
        print(f"{visit.status:<12} {visit.id}")


if __name__ == "__main__":
    asyncio.run(seed())
