import asyncio

from faststream import AckPolicy, FastStream

from app.billing.service import create_billing_record
from app.broker import BILLING_VISIT_COMPLETED_QUEUE, VISITS_EXCHANGE, create_broker
from app.contracts.events import VisitCompleted
from app.db import SessionFactory

broker = create_broker()
app = FastStream(broker)


@broker.subscriber(
    BILLING_VISIT_COMPLETED_QUEUE, VISITS_EXCHANGE, ack_policy=AckPolicy.NACK_ON_ERROR
)
async def handle_visit_completed(event: VisitCompleted) -> None:
    async with SessionFactory() as session:
        await create_billing_record(session, event)


if __name__ == "__main__":
    asyncio.run(app.run())
