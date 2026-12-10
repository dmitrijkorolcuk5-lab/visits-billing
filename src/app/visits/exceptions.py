from uuid import UUID

from app.visits.models import VisitStatus


class VisitNotFound(Exception):
    def __init__(self, visit_id: UUID) -> None:
        super().__init__(f"Visit {visit_id} not found")


class VisitNotCompletable(Exception):
    def __init__(self, status: VisitStatus) -> None:
        super().__init__(f"Visit in status {status} cannot be completed")
