import logging
import os
from pathlib import Path
from dotenv import load_dotenv
from pymongo import MongoClient
from dataclasses import dataclass

PROJECT_ROOT = Path(__file__).resolve().parents[2]
ENV_FILE = PROJECT_ROOT / ".env"
REQUIRED_ENV_VARS = ("MONGO_URI",)
logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class MongoConfig:
    mongo_uri: str

class MongoConnect:
    """
    Class to manage connection to the mongodb database using the singleton pattern
    """
    def __init__(self, env_file: Path = ENV_FILE):
        self.env_file = env_file
        load_dotenv(self.env_file)
        self.mongo_conn: MongoClient | None = None
    
    def _read_config(self) -> MongoConfig:
        missing_vars = [name for name in REQUIRED_ENV_VARS if not os.getenv(name)]
        if missing_vars:
            missing = ", ".join(missing_vars)
            raise RuntimeError(
                f"Missing MongoDB environment variable(s): {missing}. "
                f"Check {self.env_file} or your shell environment."
            )

        return MongoConfig(
            mongo_uri=os.environ["MONGO_URI"]
        )

    def get_connection(self) -> MongoClient:
        if self.mongo_conn is None:
            config = self._read_config()
            self.mongo_conn = MongoClient(config.mongo_uri)

        try:
            self.mongo_conn.admin.command("ping")
            logger.info("Successfully connected to MongoDB")
        except Exception:
            logger.exception("Could not connect to MongoDB. Cannot run queries through MongoDB")
            raise

        return self.mongo_conn

    def close(self) -> None:
        if self.mongo_conn is not None:
            self.mongo_conn.close()
