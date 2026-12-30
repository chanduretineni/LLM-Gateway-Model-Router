"""Idempotent seeding of ``model_catalog`` from ``config/pricing.seed.yaml``."""

from __future__ import annotations

import asyncio
from decimal import Decimal
from pathlib import Path
from typing import Any

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from llmgw.config import Settings, load_yaml_with_env
from llmgw.shared.db.models import ModelCatalog
from llmgw.shared.db.session import create_engine, create_session_factory
from llmgw.shared.logging import get_logger

_UPDATABLE = ("tier", "input_usd_per_mtok", "output_usd_per_mtok", "context_window")


def load_seed_rows(path: str | Path | None = None) -> list[dict[str, Any]]:
    """Parse the seed YAML into rows ready for insertion (prices as exact ``Decimal``)."""
    seed_path = Path(path) if path else Path(Settings().config_dir) / "pricing.seed.yaml"
    rows: list[dict[str, Any]] = []
    for entry in load_yaml_with_env(seed_path).get("models", []):
        row: dict[str, Any] = {
            "provider": entry["provider"],
            "model": entry["model"],
            "tier": entry["tier"],
            "input_usd_per_mtok": Decimal(str(entry["input_usd_per_mtok"])),
            "output_usd_per_mtok": Decimal(str(entry["output_usd_per_mtok"])),
        }
        if "context_window" in entry:
            row["context_window"] = int(entry["context_window"])
        rows.append(row)
    return rows


async def seed_catalog(session: AsyncSession, path: str | Path | None = None) -> int:
    """Upsert the seed rows by ``(provider, model)``; returns the number of rows processed.

    Does not commit: the caller owns the transaction.
    """
    rows = load_seed_rows(path)
    for row in rows:
        stmt = insert(ModelCatalog).values(**row)
        update = {col: stmt.excluded[col] for col in _UPDATABLE if col in row}
        await session.execute(
            stmt.on_conflict_do_update(index_elements=["provider", "model"], set_=update)
        )
    return len(rows)


async def _main() -> None:
    settings = Settings()
    engine = create_engine(settings.database_url, settings)
    try:
        async with create_session_factory(engine)() as session, session.begin():
            count = await seed_catalog(session)
        get_logger(__name__).info("catalog_seeded", rows=count)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(_main())
