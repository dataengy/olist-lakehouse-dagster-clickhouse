"""The asset graph depends on the mode, which is read when olist_dagster.definitions is imported."""

import os

os.environ.setdefault("COMPOSE_PROFILES", "ch,pg,cdc,bi")
