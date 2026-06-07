"""DuckDB connection factory."""

import os
import duckdb


def get_connection(config: dict = None, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    """
    Returns a DuckDB connection.
    Uses a persistent database file so all layers share state.
    """
    if config is None:
        from src.utils.spark_session import get_config
        config = get_config()

    db_path = config.get("duckdb", {}).get("db_path", "data/warehouse.duckdb")
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    return duckdb.connect(db_path, read_only=read_only)
