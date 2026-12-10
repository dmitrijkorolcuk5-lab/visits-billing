import uuid
from datetime import datetime
from decimal import Decimal
from enum import StrEnum

from sqlalchemy import DateTime, Enum, Index, Numeric, func, text
from sqlalchemy.orm import Mapped, mapped_column

from app.db import Base


class BillingStatus(StrEnum):
    CREATED = "Created"
    REVERSED = "Reversed"


class BillingRecord(Base):
    __tablename__ = "billing_records"
    __table_args__ = (
        Index(
            "uq_billing_records_active_visit",
            "visit_id",
            unique=True,
            postgresql_where=text("status = 'Created'"),
        ),
        {"schema": "billing"},
    )

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    visit_id: Mapped[uuid.UUID]
    amount: Mapped[Decimal] = mapped_column(Numeric(12, 2))
    status: Mapped[BillingStatus] = mapped_column(
        Enum(
            BillingStatus,
            native_enum=False,
            length=20,
            values_callable=lambda statuses: [status.value for status in statuses],
        )
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class ProcessedEvent(Base):
    """Inbox: a redelivered event is a no-op even after its billing record was reversed."""

    __tablename__ = "processed_events"
    __table_args__ = {"schema": "billing"}

    event_id: Mapped[uuid.UUID] = mapped_column(primary_key=True)
    processed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
