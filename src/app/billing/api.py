from datetime import datetime
from decimal import Decimal
from uuid import UUID

from fastapi import APIRouter
from pydantic import BaseModel, ConfigDict
from sqlalchemy import select

from app.billing.models import BillingRecord, BillingStatus
from app.db import SessionDep

router = APIRouter(prefix="/api/billing")


class BillingRecordResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    visit_id: UUID
    amount: Decimal
    status: BillingStatus
    created_at: datetime


@router.get("/records")
async def list_billing_records(
    session: SessionDep, visit_id: UUID | None = None
) -> list[BillingRecordResponse]:
    query = select(BillingRecord).order_by(BillingRecord.created_at)
    if visit_id is not None:
        query = query.where(BillingRecord.visit_id == visit_id)
    return [BillingRecordResponse.model_validate(record) for record in await session.scalars(query)]
