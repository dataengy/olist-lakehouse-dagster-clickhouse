"""Shared settings: config/config.yaml, the contract's tables and strict access to .env values."""

import os
from pathlib import Path

import yaml

from olist_core import load_contract

ROOT = Path(__file__).resolve().parent.parent
CONFIG = yaml.safe_load((ROOT / "config" / "config.yaml").read_text(encoding="utf-8"))
TABLES = {t.name: t for t in load_contract(ROOT / "core" / "contracts" / "olist.odcs.yaml")}


def env(key: str) -> str:
    """Value of `key`; a missing or empty one is an error that names it."""
    value = os.environ.get(key)
    if not value:
        raise ValueError(f"{key} is not set: fill it in .env (see .env.template)")
    return value


def uses(profile: str) -> bool:
    return profile in os.environ["COMPOSE_PROFILES"].split(",")  # may be empty: shared databases and nothing else


def through_postgres() -> bool:
    """Full mode: the data goes through Postgres and the CDC stream. Without it the CSV files go straight to ClickHouse."""
    return uses("cdc")
