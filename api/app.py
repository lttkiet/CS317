import logging
import secrets
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException, Path, Request, Response
from fastapi.security import APIKeyHeader
from psycopg2 import Error as DatabaseError

from api.config import Settings
from api.models import Label, Transaction
from api.middleware import BodyLimit
from api.store import Conflict, Store

logger = logging.getLogger(__name__)
key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


def create_app(settings=None, store=None):
    @asynccontextmanager
    async def lifespan(app):
        app.state.settings = settings or Settings.from_env()
        app.state.store = store or Store(app.state.settings.database_url)
        yield
        app.state.store.close()

    app = FastAPI(title="Fraud Detection API", version="1.0.0", lifespan=lifespan)
    app.add_middleware(BodyLimit)

    def authorize(request: Request, key: str | None = Depends(key_header)):
        if not key or not secrets.compare_digest(
            key, request.app.state.settings.api_key
        ):
            raise HTTPException(401, "Invalid API key")

    def authorize_label(request: Request, key: str | None = Depends(key_header)):
        expected = request.app.state.settings.label_api_key
        if len(expected) < 32 or not key or not secrets.compare_digest(key, expected):
            raise HTTPException(401, "Invalid operator key")

    @app.exception_handler(DatabaseError)
    async def unavailable(request, exc):
        from fastapi.responses import JSONResponse

        logger.error("Database operation failed", exc_info=exc)
        return JSONResponse(
            status_code=503,
            content={"detail": "Storage temporarily unavailable"},
            headers={"Retry-After": "5"},
        )

    @app.exception_handler(Conflict)
    async def conflict(request, exc):
        from fastapi.responses import JSONResponse

        return JSONResponse(status_code=409, content={"detail": str(exc)})

    @app.get("/health/live")
    def live():
        return {"status": "ok"}

    @app.get("/health/ready")
    def ready(request: Request):
        request.app.state.store.ready()
        return {"status": "ready"}

    @app.post("/v1/transactions", status_code=202, dependencies=[Depends(authorize)])
    def accept(tx: Transaction, request: Request, response: Response):
        created = request.app.state.store.accept(tx.model_dump(mode="json"))
        response.headers["Location"] = f"/v1/transactions/{tx.TRANSACTION_ID}"
        return {
            "transaction_id": tx.TRANSACTION_ID,
            "status": "accepted",
            "duplicate": not created,
        }

    @app.get("/v1/transactions/{tx_id}", dependencies=[Depends(authorize)])
    def get(request: Request, tx_id: int = Path(ge=0, le=2**63 - 1)):
        result = request.app.state.store.get(tx_id)
        if result is None:
            raise HTTPException(404, "Transaction not found")
        return {"transaction_id": tx_id, **result}

    @app.put("/v1/transactions/{tx_id}/label", dependencies=[Depends(authorize_label)])
    def label(label: Label, request: Request, tx_id: int = Path(ge=0, le=2**63 - 1)):
        if not request.app.state.store.label(tx_id, label):
            raise HTTPException(404, "Scored transaction not found")
        return {"transaction_id": tx_id, "status": "labeled"}

    @app.get("/v1/operations", dependencies=[Depends(authorize_label)])
    def operations(request: Request):
        return request.app.state.store.operations()

    return app


app = create_app()
