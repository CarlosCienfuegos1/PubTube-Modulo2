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

load_dotenv()

for name, value in {
    "RABBITMQ_HOST": "127.0.0.1",
    "RABBITMQ_PORT": "5672",
    "RABBITMQ_USER": "admin",
    "RABBITMQ_PASS": "admin123",
    "POSTGRES_HOST": "127.0.0.1",
    "POSTGRES_PORT": "5432",
    "POSTGRES_DB": "pubtube_events",
    "POSTGRES_USER": "pubtube",
    "POSTGRES_PASSWORD": "pubtube",
}.items():
    os.environ.setdefault(name, value)

SRC_PATH = Path(__file__).resolve().parent.parent / "src"
sys.path.insert(0, str(SRC_PATH))
