"""
broker_metrics.py — Cliente e inspector de métricas Prometheus y alertas del broker (US-B8).

Permite:
1. Parsear el formato de exposición de texto de Prometheus expuesto por RabbitMQ
   (`rabbitmq_prometheus` en `:15692/metrics`).
2. Resumir métricas clave por cola (mensajes listos, unacked, totales, consumidores,
   contadores de publicación/confirmación/reentrega) e indicadores de salud del broker
   (colas DLQ con mensajes acumulados y alarmas de memoria/disco).
3. Consultar las reglas y alertas activas evaluadas por el servidor Prometheus (`:9090`).
4. Ejecutarse por CLI (`python src/broker_metrics.py`) para diagnóstico rápido o demos.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
import re
from typing import Any, Dict, List, Optional

import httpx

from config import (
    PROMETHEUS_HOST,
    PROMETHEUS_PORT,
    RABBITMQ_HOST,
    RABBITMQ_METRICS_PORT,
)

_METRIC_LINE_RE = re.compile(
    r"^([a-zA-Z_:][a-zA-Z0-9_:]*)"
    r"(?:\{(.*)\})?"
    r"\s+([-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?|NaN|[+-]Inf)"
    r"(?:\s+\d+)?$"
)
_LABEL_PAIR_RE = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"\\])*)"')


@dataclass(frozen=True)
class MetricSample:
    name: str
    labels: Dict[str, str]
    value: float


@dataclass
class QueueMetricsSnapshot:
    queue: str
    vhost: str = "/"
    messages: float = 0.0
    messages_ready: float = 0.0
    messages_unacked: float = 0.0
    consumers: float = 0.0
    published_total: float = 0.0
    acknowledged_total: float = 0.0
    redelivered_total: float = 0.0

    @property
    def is_dlq(self) -> bool:
        return self.queue.endswith(".dlq")

    @property
    def is_retry(self) -> bool:
        return self.queue.endswith(".retry")


@dataclass
class BrokerMetricsSummary:
    queues: Dict[str, QueueMetricsSnapshot] = field(default_factory=dict)
    memory_alarm: bool = False
    disk_alarm: bool = False

    @property
    def dlq_messages(self) -> Dict[str, int]:
        """Retorna las colas .dlq que actualmente contienen al menos 1 mensaje."""
        return {
            name: int(q.messages)
            for name, q in sorted(self.queues.items())
            if q.is_dlq and q.messages > 0
        }

    @property
    def queues_without_consumers(self) -> List[str]:
        """Colas principales (no .retry ni .dlq) que tienen 0 consumidores."""
        return sorted(
            name
            for name, q in self.queues.items()
            if not q.is_dlq and not q.is_retry and q.consumers == 0
        )


def _unescape_label_value(raw: str) -> str:
    return (
        raw.replace(r"\\", "\\")
        .replace(r"\"", '"')
        .replace(r"\n", "\n")
    )


def parse_prometheus_text(raw_text: str) -> List[MetricSample]:
    """
    Convierte una respuesta en formato texto de Prometheus (/metrics)
    en una lista de muestras `MetricSample`.
    """
    samples: List[MetricSample] = []
    for raw_line in raw_text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        match = _METRIC_LINE_RE.match(line)
        if not match:
            continue
        name, raw_labels, raw_value = match.groups()
        labels: Dict[str, str] = {}
        if raw_labels:
            for key, val in _LABEL_PAIR_RE.findall(raw_labels):
                labels[key] = _unescape_label_value(val)
        samples.append(MetricSample(name=name, labels=labels, value=float(raw_value)))
    return samples


def summarize_broker_metrics(raw_text: str) -> BrokerMetricsSummary:
    """
    Construye un `BrokerMetricsSummary` a partir del payload `/metrics`
    expuesto por `rabbitmq_prometheus` con métricas por objeto habilitadas.
    """
    samples = parse_prometheus_text(raw_text)
    summary = BrokerMetricsSummary()

    queue_field_map = {
        "rabbitmq_queue_messages": "messages",
        "rabbitmq_detailed_queue_messages": "messages",
        "rabbitmq_queue_messages_ready": "messages_ready",
        "rabbitmq_detailed_queue_messages_ready": "messages_ready",
        "rabbitmq_queue_messages_unacked": "messages_unacked",
        "rabbitmq_detailed_queue_messages_unacked": "messages_unacked",
        "rabbitmq_queue_consumers": "consumers",
        "rabbitmq_detailed_queue_consumers": "consumers",
        "rabbitmq_queue_messages_published_total": "published_total",
        "rabbitmq_queue_messages_acknowledged_total": "acknowledged_total",
        "rabbitmq_queue_messages_redelivered_total": "redelivered_total",
    }

    for sample in samples:
        if sample.name == "rabbitmq_alarms_memory_used_watermark":
            summary.memory_alarm = summary.memory_alarm or (sample.value > 0)
            continue
        if sample.name == "rabbitmq_alarms_free_disk_space_watermark":
            summary.disk_alarm = summary.disk_alarm or (sample.value > 0)
            continue

        attr = queue_field_map.get(sample.name)
        queue_name = sample.labels.get("queue")
        if attr and queue_name:
            vhost = sample.labels.get("vhost", "/")
            snapshot = summary.queues.setdefault(
                queue_name,
                QueueMetricsSnapshot(queue=queue_name, vhost=vhost),
            )
            setattr(snapshot, attr, sample.value)

    return summary


def build_broker_metrics_url(
    host: Optional[str] = None,
    port: Optional[int] = None,
    path: str = "/metrics",
) -> str:
    resolved_host = (host or RABBITMQ_HOST).strip()
    resolved_port = port if port is not None else RABBITMQ_METRICS_PORT
    normalized_path = path if path.startswith("/") else f"/{path}"
    return f"http://{resolved_host}:{resolved_port}{normalized_path}"


def build_prometheus_url(
    host: Optional[str] = None,
    port: Optional[int] = None,
    path: str = "",
) -> str:
    resolved_host = (host or PROMETHEUS_HOST).strip()
    resolved_port = port if port is not None else PROMETHEUS_PORT
    if not path:
        return f"http://{resolved_host}:{resolved_port}"
    normalized_path = path if path.startswith("/") else f"/{path}"
    return f"http://{resolved_host}:{resolved_port}{normalized_path}"


def fetch_broker_metrics_text(
    host: Optional[str] = None,
    port: Optional[int] = None,
    timeout: float = 5.0,
) -> str:
    """Obtiene el texto crudo de `/metrics` desde el exporter de RabbitMQ."""
    url = build_broker_metrics_url(host=host, port=port, path="/metrics")
    response = httpx.get(url, timeout=timeout)
    response.raise_for_status()
    return response.text


def fetch_broker_metrics_summary(
    host: Optional[str] = None,
    port: Optional[int] = None,
    timeout: float = 5.0,
) -> BrokerMetricsSummary:
    """Consulta RabbitMQ `:15692/metrics` y retorna el resumen estructurado."""
    raw = fetch_broker_metrics_text(host=host, port=port, timeout=timeout)
    return summarize_broker_metrics(raw)


def fetch_prometheus_rules(
    host: Optional[str] = None,
    port: Optional[int] = None,
    timeout: float = 5.0,
) -> List[Dict[str, Any]]:
    """Consulta los grupos de reglas cargados en Prometheus (`/api/v1/rules`)."""
    url = build_prometheus_url(host=host, port=port, path="/api/v1/rules")
    response = httpx.get(url, params={"type": "alert"}, timeout=timeout)
    response.raise_for_status()
    payload = response.json()
    if payload.get("status") != "success":
        raise RuntimeError(f"Respuesta inesperada de Prometheus: {payload}")
    return payload.get("data", {}).get("groups", [])


def fetch_prometheus_alerts(
    host: Optional[str] = None,
    port: Optional[int] = None,
    timeout: float = 5.0,
) -> List[Dict[str, Any]]:
    """Consulta las alertas activas (pending/firing) en Prometheus (`/api/v1/alerts`)."""
    url = build_prometheus_url(host=host, port=port, path="/api/v1/alerts")
    response = httpx.get(url, timeout=timeout)
    response.raise_for_status()
    payload = response.json()
    if payload.get("status") != "success":
        raise RuntimeError(f"Respuesta inesperada de Prometheus: {payload}")
    return payload.get("data", {}).get("alerts", [])


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Inspecciona métricas Prometheus de RabbitMQ y alertas activas."
    )
    parser.add_argument("--rabbitmq-host", default=RABBITMQ_HOST)
    parser.add_argument("--rabbitmq-metrics-port", type=int, default=RABBITMQ_METRICS_PORT)
    parser.add_argument("--prometheus-host", default=PROMETHEUS_HOST)
    parser.add_argument("--prometheus-port", type=int, default=PROMETHEUS_PORT)
    args = parser.parse_args()

    print("=== PubTube Módulo 2 — Estado de Métricas del Broker (Prometheus) ===")
    summary = fetch_broker_metrics_summary(
        host=args.rabbitmq_host,
        port=args.rabbitmq_metrics_port,
    )
    print(
        f"Alarmas de recursos -> Memoria: {'ACTIVA' if summary.memory_alarm else 'OK'} | "
        f"Disco: {'ACTIVA' if summary.disk_alarm else 'OK'}"
    )
    print(f"Colas monitoreadas: {len(summary.queues)}")
    for name in sorted(summary.queues):
        q = summary.queues[name]
        print(
            f"  - {q.queue:<28} total={int(q.messages):<4} "
            f"ready={int(q.messages_ready):<4} unacked={int(q.messages_unacked):<4} "
            f"consumers={int(q.consumers)}"
        )

    if summary.dlq_messages:
        print("\n[ALERTA DLQ] Colas DLQ con mensajes retenidos:")
        for dlq, count in summary.dlq_messages.items():
            print(f"  * {dlq}: {count} mensaje(s)")
    else:
        print("\n[OK] Sin mensajes acumulados en colas DLQ.")

    try:
        alerts = fetch_prometheus_alerts(
            host=args.prometheus_host,
            port=args.prometheus_port,
        )
        print(f"\n=== Alertas activas en Prometheus ({len(alerts)}) ===")
        for alert in alerts:
            labels = alert.get("labels", {})
            state = alert.get("state", "unknown").upper()
            summary_txt = alert.get("annotations", {}).get("summary", "")
            print(
                f"  [{state}] {labels.get('alertname')} "
                f"(severity={labels.get('severity')}, queue={labels.get('queue', '-')}): "
                f"{summary_txt}"
            )
    except httpx.HTTPError as exc:
        print(f"\n[INFO] Servidor Prometheus no disponible en este momento: {exc}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
