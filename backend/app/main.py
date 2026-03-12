from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from .config import CORS_ORIGINS
from .db import init_db_with_retry
from .routers import ai, auth, data, files, ontology, db, workspaces, competency, model_api, rag


def create_app() -> FastAPI:
    app = FastAPI(title="data2ontology-backend", version="1.0.0")

    default_dev_origins = [
        "http://localhost:5173",
        "http://127.0.0.1:5173",
        "http://localhost:4173",
        "http://127.0.0.1:4173",
    ]
    cors_origins = CORS_ORIGINS or default_dev_origins

    app.add_middleware(
        CORSMiddleware,
        allow_origins=cors_origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    app.include_router(auth.router)
    app.include_router(ai.router)
    app.include_router(data.router)
    app.include_router(files.router)
    app.include_router(ontology.router)
    app.include_router(db.router)
    app.include_router(workspaces.router)
    app.include_router(competency.router)
    app.include_router(model_api.router)
    app.include_router(rag.router)

    @app.on_event("startup")
    def _startup() -> None:
        init_db_with_retry()

    return app


app = create_app()
