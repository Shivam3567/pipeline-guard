"""Gold layer: business-ready SQL aggregates over Silver."""

from .build_gold import (
    SQL_DIR,
    GoldBuildError,
    GoldResult,
    build_gold,
    build_gold_table,
    load_sql,
)

__all__ = [
    "SQL_DIR",
    "GoldBuildError",
    "GoldResult",
    "build_gold",
    "build_gold_table",
    "load_sql",
]
