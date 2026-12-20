import os
from dotenv import load_dotenv

# Cargar variables del archivo .env local (ignorado por git)
load_dotenv()


def _require(name: str) -> str:
    """Lee una variable de entorno obligatoria. Falla descriptivamente si no existe."""
    value = os.getenv(name)
    if not value:
        raise KeyError(
            f"La variable de entorno '{name}' no está definida.\n"
            f"Crea un archivo '.env' en la raíz del proyecto copiando '.env.example':\n"
            f"  cp .env.example .env\n"
            f"Luego define el valor de '{name}' en ese archivo."
        )
    return value.strip()


RABBITMQ_HOST: str = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT: int = int(os.getenv("RABBITMQ_PORT", "5672"))
RABBITMQ_METRICS_PORT: int = int(os.getenv("RABBITMQ_METRICS_PORT", "15692"))
RABBITMQ_USER: str = _require("RABBITMQ_USER")
RABBITMQ_PASS: str = _require("RABBITMQ_PASS")

PROMETHEUS_HOST: str = os.getenv("PROMETHEUS_HOST", "127.0.0.1")
PROMETHEUS_PORT: int = int(os.getenv("PROMETHEUS_PORT", "9090"))

POSTGRES_HOST: str = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT: int = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB: str = _require("POSTGRES_DB")
POSTGRES_USER: str = _require("POSTGRES_USER")
POSTGRES_PASSWORD: str = _require("POSTGRES_PASSWORD")

SCHEMA_REGISTRY_PORT: int = int(os.getenv("SCHEMA_REGISTRY_PORT", "8081"))
SCHEMA_REGISTRY_URL: str = os.getenv(
    "SCHEMA_REGISTRY_URL", f"http://127.0.0.1:{SCHEMA_REGISTRY_PORT}"
).rstrip("/")
SCHEMA_REGISTRY_ENABLED: bool = os.getenv(
    "SCHEMA_REGISTRY_ENABLED", "false"
).strip().lower() in ("1", "true", "yes")
SCHEMA_REGISTRY_STRICT: bool = os.getenv(
    "SCHEMA_REGISTRY_STRICT", "true"
).strip().lower() in ("1", "true", "yes")
SCHEMA_REGISTRY_TIMEOUT: float = float(os.getenv("SCHEMA_REGISTRY_TIMEOUT", "5.0"))
