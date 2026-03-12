import os
from dotenv import load_dotenv

load_dotenv()


def _get_env(name: str, default: str | None = None) -> str | None:
    value = os.getenv(name)
    if value is None or value == "":
        return default
    return value


def _get_env_int(name: str, default: int) -> int:
    raw = _get_env(name, str(default))
    try:
        return int(raw or default)
    except Exception:
        return default


def _get_env_float(name: str, default: float) -> float:
    raw = _get_env(name, str(default))
    try:
        return float(raw or default)
    except Exception:
        return default


OPENAI_API_KEY = _get_env("OPENAI_API_KEY")
OPENAI_BASE_URL = _get_env("OPENAI_BASE_URL", "https://api.openai.com/v1")
OPENAI_MODEL = _get_env("OPENAI_MODEL", "gpt-4o-mini")

CORS_ORIGINS = [
    origin.strip()
    for origin in (_get_env("CORS_ORIGINS", "") or "").split(",")
    if origin.strip()
]

DATA_DIR = os.path.join(os.path.dirname(__file__), "data")
FILES_DIR = os.path.join(DATA_DIR, "files")

ONTOLOGY_DB_URL = _get_env("ONTOLOGY_DB_URL")
ONTOLOGY_DB_HOST = _get_env("ONTOLOGY_DB_HOST", "localhost") or "localhost"
ONTOLOGY_DB_PORT = int(_get_env("ONTOLOGY_DB_PORT", "5432") or "5432")
ONTOLOGY_DB_NAME = _get_env("ONTOLOGY_DB_NAME", "ontology") or "ontology"
ONTOLOGY_DB_USER = _get_env("ONTOLOGY_DB_USER", "postgres") or "postgres"
ONTOLOGY_DB_PASSWORD = _get_env("ONTOLOGY_DB_PASSWORD", "") or ""
ONTOLOGY_DB_SSLMODE = _get_env("ONTOLOGY_DB_SSLMODE", "prefer") or "prefer"
ONTOLOGY_DB_CONNECT_TIMEOUT = max(1, _get_env_int("ONTOLOGY_DB_CONNECT_TIMEOUT", 5))
ONTOLOGY_DB_STARTUP_MAX_RETRIES = max(0, _get_env_int("ONTOLOGY_DB_STARTUP_MAX_RETRIES", 60))
ONTOLOGY_DB_STARTUP_RETRY_INTERVAL = max(0.2, _get_env_float("ONTOLOGY_DB_STARTUP_RETRY_INTERVAL", 2.0))

# Optional dedicated database name for persisting extracted unstructured records
# (unstructured_data_event_core / unstructured_data_action_core / unstructured_data_logic_core).
UNSTRUCTURED_DATA_TARGET_DB_NAME = _get_env("UNSTRUCTURED_DATA_TARGET_DB_NAME", "unstructured_data") or "unstructured_data"

NEO4J_URI = _get_env("NEO4J_URI", "bolt://localhost:7687") or "bolt://localhost:7687"
NEO4J_USER = _get_env("NEO4J_USER", "neo4j") or "neo4j"
NEO4J_PASSWORD = _get_env("NEO4J_PASSWORD", "") or ""
NEO4J_DATABASE = _get_env("NEO4J_DATABASE", "neo4j") or "neo4j"
NEO4J_CONNECT_TIMEOUT = max(1, _get_env_int("NEO4J_CONNECT_TIMEOUT", 10))
NEO4J_WRITE_BATCH_SIZE = max(100, _get_env_int("NEO4J_WRITE_BATCH_SIZE", 500))

JWT_SECRET = _get_env("JWT_SECRET", "data2ontology-default-secret-change-in-production") or "data2ontology-default-secret-change-in-production"
JWT_EXPIRE_HOURS = _get_env_int("JWT_EXPIRE_HOURS", 168)
JWT_ALGORITHM = "HS256"

# Default DB connection (auto-created for each new user's default workspace)
DEFAULT_DB_TYPE = _get_env("DEFAULT_DB_TYPE", "postgresql")
DEFAULT_DB_HOST = _get_env("DEFAULT_DB_HOST", "115.190.50.247")
DEFAULT_DB_PORT = _get_env_int("DEFAULT_DB_PORT", 5432)
DEFAULT_DB_USERNAME = _get_env("DEFAULT_DB_USERNAME", "mydb")
DEFAULT_DB_PASSWORD = _get_env("DEFAULT_DB_PASSWORD", "root")
DEFAULT_DB_DATABASE = _get_env("DEFAULT_DB_DATABASE", "cloudforai@123")
