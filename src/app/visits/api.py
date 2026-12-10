from datetime import datetime
from decimal import Decimal
from uuid import UUID

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, ConfigDict
from sqlalchemy import select

from app.db import SessionDep
from app.visits.exceptions import VisitNotCompletable, VisitNotFound
from app.visits.models import Visit, VisitStatus
from app.visits.service import complete_visit

router = APIRouter(prefix="/api/visits")


class VisitResponse(BaseModel):
    id: UUID
    status: VisitStatus


class VisitDetails(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    start_date_time: datetime
    end_date_time: datetime
    description: str
    rate: Decimal
    status: VisitStatus


@router.get("")
async def list_visits(session: SessionDep) -> list[VisitDetails]:
    visits = await session.scalars(select(Visit).order_by(Visit.start_date_time))
    return [VisitDetails.model_validate(visit) for visit in visits]


@router.post("/{visit_id}/complete")
async def complete(visit_id: UUID, session: SessionDep) -> VisitResponse:
    try:
        visit = await complete_visit(session, visit_id)
    except VisitNotFound as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
    except VisitNotCompletable as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    return VisitResponse(id=visit.id, status=visit.status)
