"""One place that reads configuration: environment variables (from .env, passed in by
docker-compose) and config/settings.yaml. Jobs import from here; they never hard-code a
host, password, port or path."""
import os
from pathlib import Path

import yaml


def _env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Environment variable {name} is not set (check .env / docker-compose.yml)")
    return value


# What the STG writes into a TEXT column whose value is missing in the source. The DWH never holds a NULL text.
# Numbers, dates and true/false stay NULL (a 0 or -1 would spoil sums and averages).
NOT_STATED = "Not stated"

SETTINGS_PATH = Path(os.environ.get("SETTINGS_FILE", "/opt/jobpulse/config/settings.yaml"))


def settings() -> dict:
    with open(SETTINGS_PATH, encoding="utf-8") as f:
        return yaml.safe_load(f)


def data_dir() -> Path:
    return Path(_env("DATA_MOUNT"))


def landing_file(key: str) -> str:
    """Full path of a landing file, by its key in settings.yaml (e.g. 'universities')."""
    return str(data_dir() / settings()["landing"][key])


def jdbc(layer: str) -> dict:
    """JDBC options for one layer: 'ods', 'stg' or 'dwh'."""
    db = settings()["databases"][layer]
    return {
        "url": f"jdbc:postgresql://{_env('PG_HOST')}:{_env('PG_INTERNAL_PORT')}/{db}",
        "user": _env("PG_USER"),
        "password": _env("PG_PASSWORD"),
        "driver": "org.postgresql.Driver",
    }


def pg_connect_args(layer: str) -> dict:
    """Arguments for psycopg2.connect() (plain SQL such as TRUNCATE and row counts), for 'ods', 'stg' or 'dwh'."""
    return {
        "host": _env("PG_HOST"),
        "port": int(_env("PG_INTERNAL_PORT")),
        "dbname": settings()["databases"][layer],
        "user": _env("PG_USER"),
        "password": _env("PG_PASSWORD"),
    }
