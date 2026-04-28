from __future__ import annotations

import os
import logging
from dataclasses import dataclass
from pathlib import Path

import psycopg
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
ENV_FILE = PROJECT_ROOT / ".env"
REQUIRED_ENV_VARS = ("DB_NAME", "DB_USER", "DB_PASSWORD", "DB_HOST", "DB_PORT")
logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class PGConfig:
    dbname: str
    user: str
    password: str
    host: str
    port: int


class PGConnect:
    """
    Lazily creates and reuses a PostgreSQL connection configured from environment variables.
    """

    def __init__(self, env_file: Path = ENV_FILE):
        self.env_file = env_file
        load_dotenv(self.env_file)
        self.pg_conn: psycopg.Connection | None = None

    def _read_config(self) -> PGConfig:
        missing_vars = [name for name in REQUIRED_ENV_VARS if not os.getenv(name)]
        if missing_vars:
            missing = ", ".join(missing_vars)
            raise RuntimeError(
                f"Missing PostgreSQL environment variable(s): {missing}. "
                f"Check {self.env_file} or your shell environment."
            )

        try:
            port = int(os.environ["DB_PORT"])
        except ValueError as exc:
            raise RuntimeError("DB_PORT must be an integer.") from exc

        return PGConfig(
            dbname=os.environ["DB_NAME"],
            user=os.environ["DB_USER"],
            password=os.environ["DB_PASSWORD"],
            host=os.environ["DB_HOST"],
            port=port,
        )

    def get_connection(self) -> psycopg.Connection:
        if self.pg_conn is None or self.pg_conn.closed:
            config = self._read_config()

            self.pg_conn = psycopg.connect(
                dbname=config.dbname,
                user=config.user,
                password=config.password,
                host=config.host,
                port=config.port,
            )

        try:
            with self.pg_conn.cursor() as cur:
                cur.execute("SELECT version();")
                db_version = cur.fetchone()
                logger.info("Successfully connected to PostgreSQL: %s", db_version[0])
        except Exception:
            logger.exception("Failed to validate PostgreSQL connection")
            raise

        return self.pg_conn

    def close(self) -> None:
        if self.pg_conn is not None and not self.pg_conn.closed:
            self.pg_conn.close()
