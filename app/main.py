"""FastAPI control plane for triggering and inspecting incremental syncs."""

from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Any

from fastapi import BackgroundTasks, FastAPI, HTTPException

from app import __version__
from app.config import get_settings
from app.connectors.github import GithubConnector
from app.connectors.hubspot import HubspotConnector
from app.connectors.stripe import StripeConnector
from app.core.base_connector import BaseConnector
from app.core.http_client import ResilientHttpClient
from app.core.state_manager import StateManager
from app.db.connection import dispose_engine, get_engine, ping
from app.db.loader import Loader

logger = logging.getLogger(__name__)

CONNECTOR_CLASSES: dict[str, type[BaseConnector]] = {
    "github": GithubConnector,
    "stripe": StripeConnector,
    "hubspot": HubspotConnector,
}


def build_connector(name: str) -> BaseConnector:
    settings = get_settings()
    engine = get_engine()
    http = ResilientHttpClient(
        timeout=settings.http_timeout,
        max_retries=settings.http_max_retries,
        backoff_min=settings.http_backoff_min,
        backoff_max=settings.http_backoff_max,
        jitter=settings.http_jitter,
    )
    state = StateManager(engine)
    loader = Loader(engine, batch_size=settings.batch_size)

    try:
        if name == "github":
            return GithubConnector(
                http,
                state,
                loader,
                token=settings.github_token,
                owner=settings.github_owner,
                repo=settings.github_repo,
                api_url=settings.github_api_url,
                per_page=settings.github_per_page,
            )
        if name == "stripe":
            return StripeConnector(
                http,
                state,
                loader,
                api_key=settings.stripe_api_key,
                api_url=settings.stripe_api_url,
                page_size=settings.stripe_page_size,
            )
        if name == "hubspot":
            return HubspotConnector(
                http,
                state,
                loader,
                token=settings.hubspot_token,
                api_url=settings.hubspot_api_url,
                page_size=settings.hubspot_page_size,
            )
    except Exception:
        http.close()
        raise
    raise KeyError(f"Unknown connector {name!r}")


def _run_sync(connector: BaseConnector, stream: str) -> None:
    try:
        result = connector.run_sync(stream)
        logger.info("Sync finished: %s", result.as_dict())
    except Exception:
        logger.exception("Sync failed for %s/%s", connector.source_name, stream)
    finally:
        connector.close()


async def _initialize_database(attempts: int = 10) -> bool:
    for attempt in range(1, attempts + 1):
        try:
            await asyncio.to_thread(lambda: StateManager(get_engine()).init_schema())
            logger.info("Initialized %s metadata table", "_etl_sync_state")
            return True
        except Exception as exc:
            logger.warning(
                "Database not ready (attempt %s/%s): %s", attempt, attempts, exc
            )
            if attempt < attempts:
                await asyncio.sleep(min(2 * attempt, 10))
    logger.error("Could not initialize the state table; is MySQL running?")
    return False


@asynccontextmanager
async def lifespan(app: FastAPI):
    await _initialize_database()
    yield
    dispose_engine()


app = FastAPI(
    title=get_settings().app_name,
    version=__version__,
    lifespan=lifespan,
)


@app.get("/")
def root() -> dict[str, Any]:
    return {
        "name": get_settings().app_name,
        "version": __version__,
        "docs": "/docs",
        "connectors": list(CONNECTOR_CLASSES),
    }


@app.get("/health")
def health() -> dict[str, str]:
    try:
        ping()
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"database unavailable: {exc}") from exc
    return {"status": "ok"}


@app.get("/connectors")
def list_connectors() -> dict[str, Any]:
    settings = get_settings()
    configured = {
        "github": bool(settings.github_token),
        "stripe": bool(settings.stripe_api_key),
        "hubspot": bool(settings.hubspot_token),
    }
    return {
        "connectors": [
            {
                "name": name,
                "streams": list(cls.streams),
                "configured": configured.get(name, False),
            }
            for name, cls in CONNECTOR_CLASSES.items()
        ]
    }


@app.post("/sync/{connector}/{stream}", status_code=202)
def trigger_sync(
    connector: str,
    stream: str,
    background_tasks: BackgroundTasks,
) -> dict[str, str]:
    if connector not in CONNECTOR_CLASSES:
        raise HTTPException(
            status_code=404,
            detail=f"Unknown connector {connector!r}. Try one of {list(CONNECTOR_CLASSES)}.",
        )
    if stream not in CONNECTOR_CLASSES[connector].streams:
        raise HTTPException(
            status_code=404,
            detail=f"Unknown stream {stream!r}. Try one of {list(CONNECTOR_CLASSES[connector].streams)}.",
        )
    try:
        instance = build_connector(connector)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    background_tasks.add_task(_run_sync, instance, stream)
    return {
        "status": "scheduled",
        "connector": connector,
        "stream": stream,
    }


@app.get("/sync/status")
def sync_status() -> dict[str, Any]:
    return {"states": StateManager(get_engine()).list_states()}


@app.get("/sync/status/{connector}/{stream}")
def sync_status_one(connector: str, stream: str) -> dict[str, Any]:
    state = StateManager(get_engine()).get_state(connector, stream)
    if state is None:
        raise HTTPException(
            status_code=404,
            detail=f"No sync has run for {connector}/{stream} yet.",
        )
    return state
