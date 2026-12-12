"""SQLAlchemy engine factory with connection pooling."""

from __future__ import annotations

from functools import lru_cache

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from app.config import get_settings


@lru_cache
def get_engine() -> Engine:
    settings = get_settings()
    url = settings.database_url
    options: dict[str, object] = {
        "pool_pre_ping": True,
        "future": True,
    }
    if not url.startswith("sqlite"):
        options.update(
            pool_size=settings.db_pool_size,
            max_overflow=settings.db_pool_size,
            pool_recycle=settings.db_pool_recycle,
        )
    return create_engine(url, **options)


def ping(engine: Engine | None = None) -> bool:
    engine = engine or get_engine()
    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
    return True


def dispose_engine() -> None:
    get_engine().dispose()
