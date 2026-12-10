from datetime import datetime
from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel, ConfigDict


class VisitCompleted(BaseModel):
    model_config = ConfigDict(frozen=True)

    event_id: UUID
    visit_id: UUID
    rate: Decimal
    start_date_time: datetime
    end_date_time: datetime
