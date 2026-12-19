"""
Agrega src/ al path de Python para que los tests puedan hacer
'from envelope import EventEnvelope' sin necesidad de convertir
el proyecto en un paquete instalable.

pytest carga este archivo automáticamente antes de correr los tests
en este directorio (y subdirectorios).
"""
import os
import sys
from pathlib import Path

from dotenv import load_dotenv

ROOT_PATH = Path(__file__).resolve().parent.parent
load_dotenv(ROOT_PATH / ".env")

# Defaults match docker-compose.yml; values from the shell or .env take precedence.
for name, value in {
    "RABBITMQ_HOST": "127.0.0.1",
    "RABBITMQ_METRICS_PORT": "15692",
    "RABBITMQ_USER": "admin",
    "RABBITMQ_PASS": "admin123",
    "PROMETHEUS_HOST": "127.0.0.1",
    "PROMETHEUS_PORT": "9090",
    "POSTGRES_HOST": "127.0.0.1",
    "POSTGRES_DB": "pubtube_events",
    "POSTGRES_USER": "pubtube",
    "POSTGRES_PASSWORD": "pubtube",
}.items():
    os.environ.setdefault(name, value)

if os.name == "nt":
    for name in ("RABBITMQ_HOST", "POSTGRES_HOST"):
        if os.environ[name].strip().lower() == "localhost":
            os.environ[name] = "127.0.0.1"

SRC_PATH = ROOT_PATH / "src"
sys.path.insert(0, str(SRC_PATH))