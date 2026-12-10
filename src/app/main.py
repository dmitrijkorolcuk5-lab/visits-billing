from fastapi import FastAPI

from app.billing.api import router as billing_router
from app.visits.api import router as visits_router

app = FastAPI(title="Visits & Billing")
app.include_router(visits_router)
app.include_router(billing_router)
