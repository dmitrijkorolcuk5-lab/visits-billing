import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime

from aio_pika.exceptions import AMQPError, ChannelInvalidStateError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.broker import VISITS_EXCHANGE, create_broker
from app.db import SessionFactory
from app.visits.models import OutboxEvent

BATCH_SIZE = 100
POLL_INTERVAL_SECONDS = 1.0
PUBLISH_ERRORS = (AMQPError, ChannelInvalidStateError, OSError, TimeoutError)

logger = logging.getLogger(__name__)


async def publish_pending(
    session_factory: async_sessionmaker[AsyncSession],
    publish: Callable[[OutboxEvent], Awaitable[None]],
) -> int:
    # If a publish fails mid-batch the whole batch is retried, so earlier events may go out twice.
    # Delivery is at-least-once; the consumer de-duplicates by event id.
    async with session_factory() as session, session.begin():
        events = (
            await session.scalars(
                select(OutboxEvent)
                .where(OutboxEvent.published_at.is_(None))
                .order_by(OutboxEvent.created_at)
                .limit(BATCH_SIZE)
                .with_for_update(skip_locked=True)
            )
        ).all()
        for event in events:
            await publish(event)
            event.published_at = datetime.now(UTC)
    return len(events)


async def run() -> None:
    broker = create_broker()

    async def publish(event: OutboxEvent) -> None:
        await broker.publish(
            event.payload,
            exchange=VISITS_EXCHANGE,
            routing_key=event.event_type,
            message_id=str(event.id),
            persist=True,
            mandatory=True,
            timeout=5,
        )

    while True:
        published = 0
        try:
            await broker.connect()
            # broker.publish never declares the exchange, so the relay owns its declaration.
            await broker.declare_exchange(VISITS_EXCHANGE)
            published = await publish_pending(SessionFactory, publish)
        except PUBLISH_ERRORS:
            logger.exception("Outbox publish failed, retrying in %s s", POLL_INTERVAL_SECONDS)
        if published < BATCH_SIZE:
            await asyncio.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(run())
