"""
Pruebas unitarias, de contrato de configuración y de integración para US-B8:
Exporter de métricas del broker (Prometheus) y alertas.
"""

from __future__ import annotations

import json
from pathlib import Path
import re
import time
import uuid

import httpx
import pika
import pika.exceptions
import pytest
import yaml

import broker_metrics
from broker_metrics import (
    build_broker_metrics_url,
    build_prometheus_url,
    fetch_broker_metrics_summary,
    fetch_prometheus_alerts,
    fetch_prometheus_rules,
    parse_prometheus_text,
    summarize_broker_metrics,
)
from config import (
    PROMETHEUS_HOST,
    PROMETHEUS_PORT,
    RABBITMQ_HOST,
    RABBITMQ_METRICS_PORT,
    RABBITMQ_PASS,
    RABBITMQ_PORT,
    RABBITMQ_USER,
)

ROOT_DIR = Path(__file__).resolve().parent.parent

SAMPLE_PROMETHEUS_PAYLOAD = """
# HELP rabbitmq_alarms_memory_used_watermark Memory high watermark alarm
# TYPE rabbitmq_alarms_memory_used_watermark gauge
rabbitmq_alarms_memory_used_watermark 0
# HELP rabbitmq_alarms_free_disk_space_watermark Free disk space watermark alarm
# TYPE rabbitmq_alarms_free_disk_space_watermark gauge
rabbitmq_alarms_free_disk_space_watermark 0
# HELP rabbitmq_queue_messages Total messages in a queue
# TYPE rabbitmq_queue_messages gauge
rabbitmq_queue_messages{vhost="/",queue="q.m2.saga"} 3
rabbitmq_queue_messages{vhost="/",queue="q.m4.experience.dlq"} 2
rabbitmq_queue_messages{vhost="/",queue="q.m1.content.dlq"} 0
rabbitmq_queue_messages{vhost="/",queue="q.m4.experience.retry"} 4
# TYPE rabbitmq_queue_messages_ready gauge
rabbitmq_queue_messages_ready{vhost="/",queue="q.m2.saga"} 2
rabbitmq_queue_messages_ready{vhost="/",queue="q.m4.experience"} 0
# TYPE rabbitmq_queue_messages_unacked gauge
rabbitmq_queue_messages_unacked{vhost="/",queue="q.m2.saga"} 1
# TYPE rabbitmq_queue_consumers gauge
rabbitmq_queue_consumers{vhost="/",queue="q.m2.saga"} 1
rabbitmq_queue_consumers{vhost="/",queue="q.m4.experience"} 0
rabbitmq_queue_consumers{vhost="/",queue="q.m4.experience.dlq"} 0
rabbitmq_queue_consumers{vhost="/",queue="q.m4.experience.retry"} 0
# TYPE rabbitmq_queue_messages_published_total counter
rabbitmq_queue_messages_published_total{vhost="/",queue="q.m2.saga"} 42
# TYPE rabbitmq_queue_messages_acknowledged_total counter
rabbitmq_queue_messages_acknowledged_total{vhost="/",queue="q.m2.saga"} 39
# TYPE rabbitmq_queue_messages_redelivered_total counter
rabbitmq_queue_messages_redelivered_total{vhost="/",queue="q.m2.saga"} 1
"""


# ─── Pruebas de configuración declarativa (Infraestructura como Código) ───────


def test_rabbitmq_enabled_plugins_activa_prometheus_y_management():
    plugins_file = ROOT_DIR / "rabbitmq" / "enabled_plugins"
    raw_bytes = plugins_file.read_bytes()
    assert not raw_bytes.startswith(b"\xef\xbb\xbf"), "enabled_plugins no debe tener UTF-8 BOM"

    content = raw_bytes.decode("utf-8").strip()
    assert content.startswith("[") and content.endswith("]."), (
        "enabled_plugins debe terminar en punto según sintaxis de términos Erlang"
    )
    assert "rabbitmq_management" in content
    assert "rabbitmq_prometheus" in content


def test_rabbitmq_conf_habilita_puerto_15692_y_metricas_por_objeto():
    conf_text = (ROOT_DIR / "rabbitmq" / "rabbitmq.conf").read_text(encoding="utf-8")
    settings = {}
    for raw_line in conf_text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        key, _, value = line.partition("=")
        settings[key.strip()] = value.strip()

    assert settings.get("definitions.import_backend") == "local_filesystem"
    assert settings.get("definitions.local.path") == "/etc/rabbitmq/definitions.json"
    assert settings.get("prometheus.tcp.port") == "15692"
    assert settings.get("prometheus.return_per_object_metrics") == "true"


def test_docker_compose_integra_exporter_y_prometheus_sin_alertmanager():
    compose = yaml.safe_load((ROOT_DIR / "docker-compose.yml").read_text(encoding="utf-8"))
    services = compose["services"]

    assert "rabbitmq" in services
    assert "prometheus" in services
    assert "alertmanager" not in services

    rmq_ports = " ".join(services["rabbitmq"]["ports"])
    assert ":15692" in rmq_ports and "15692" in rmq_ports
    rmq_volumes = " ".join(services["rabbitmq"]["volumes"])
    assert "/etc/rabbitmq/enabled_plugins" in rmq_volumes

    prom = services["prometheus"]
    prom_ports = " ".join(prom["ports"])
    assert ":9090" in prom_ports
    assert prom["image"].startswith("prom/prometheus:")
    assert "healthcheck" in prom
    assert "rabbitmq" in prom.get("depends_on", {})
    prom_volumes = " ".join(prom["volumes"])
    assert "/etc/prometheus/prometheus.yml" in prom_volumes
    assert "/etc/prometheus/alert_rules.yml" in prom_volumes
    assert "prometheus_data:/prometheus" in prom_volumes
    assert "prometheus_data" in compose.get("volumes", {})


def test_prometheus_yml_configura_scrape_a_rabbitmq_y_reglas():
    prom_cfg = yaml.safe_load(
        (ROOT_DIR / "prometheus" / "prometheus.yml").read_text(encoding="utf-8")
    )

    assert "/etc/prometheus/alert_rules.yml" in prom_cfg["rule_files"]

    jobs = {job["job_name"]: job for job in prom_cfg["scrape_configs"]}
    assert "rabbitmq" in jobs
    rmq_job = jobs["rabbitmq"]
    assert rmq_job.get("metrics_path", "/metrics") == "/metrics"
    targets = [
        target
        for static_cfg in rmq_job["static_configs"]
        for target in static_cfg["targets"]
    ]
    assert "rabbitmq:15692" in targets


def test_alert_rules_yml_cubre_disponibilidad_dlq_consumidores_y_backlog():
    rules_doc = yaml.safe_load(
        (ROOT_DIR / "prometheus" / "alert_rules.yml").read_text(encoding="utf-8")
    )
    definitions = json.loads(
        (ROOT_DIR / "rabbitmq" / "definitions.json").read_text(encoding="utf-8")
    )
    defined_queues = {q["name"] for q in definitions["queues"]}

    groups = rules_doc.get("groups", [])
    assert len(groups) >= 3

    alerts_by_name = {}
    for group in groups:
        assert group.get("name")
        for rule in group.get("rules", []):
            name = rule["alert"]
            assert name not in alerts_by_name, f"Alerta duplicada: {name}"
            alerts_by_name[name] = rule

            assert rule.get("expr") and rule["expr"].strip()
            assert rule.get("for") and rule["for"].strip()

            labels = rule.get("labels", {})
            assert labels.get("severity") in {"critical", "warning"}
            assert labels.get("module") == "module-2"
            assert labels.get("category")

            annotations = rule.get("annotations", {})
            assert annotations.get("summary")
            assert annotations.get("description")

    expected_alerts = {
        "RabbitMQBrokerDown",
        "RabbitMQMemoryAlarmActive",
        "RabbitMQDiskSpaceAlarmActive",
        "PubTubeDLQMessagesDetected",
        "PubTubeRetryQueueAccumulation",
        "PubTubeSagaWorkerDisconnected",
        "PubTubeQueueMessagesWithoutConsumer",
        "PubTubeQueueHighBacklog",
        "PubTubeUnackedMessagesStuck",
    }
    assert expected_alerts <= set(alerts_by_name)

    # Verificar que la regex de DLQ coincida con todas las colas .dlq reales de definitions.json
    dlq_pattern = re.compile(r".*\.dlq$")
    dlq_queues = {q for q in defined_queues if q.endswith(".dlq")}
    assert len(dlq_queues) >= 6
    assert all(dlq_pattern.match(q) for q in dlq_queues)
    assert "q.m2.saga" in defined_queues
    assert "q.m2.saga" in alerts_by_name["PubTubeSagaWorkerDisconnected"]["expr"]


# ─── Pruebas unitarias de src/broker_metrics.py ──────────────────────────────


def test_parse_prometheus_text_procesa_labels_escapados_y_notacion_cientifica():
    raw = (
        '# HELP custom_metric Ejemplo\n'
        '# TYPE custom_metric gauge\n'
        'custom_metric{queue="q.test",note="valor \\"citado\\""} 1.5e+02 1700000000\n'
    )
    samples = parse_prometheus_text(raw)

    assert len(samples) == 1
    assert samples[0].name == "custom_metric"
    assert samples[0].labels == {"queue": "q.test", "note": 'valor "citado"'}
    assert samples[0].value == 150.0


def test_summarize_broker_metrics_extrae_colas_dlq_consumidores_y_alarmas():
    summary = summarize_broker_metrics(SAMPLE_PROMETHEUS_PAYLOAD)

    assert summary.memory_alarm is False
    assert summary.disk_alarm is False

    saga_q = summary.queues["q.m2.saga"]
    assert saga_q.messages == 3.0
    assert saga_q.messages_ready == 2.0
    assert saga_q.messages_unacked == 1.0
    assert saga_q.consumers == 1.0
    assert saga_q.published_total == 42.0
    assert saga_q.acknowledged_total == 39.0
    assert saga_q.redelivered_total == 1.0

    # Solo incluye DLQs con mensajes > 0 (ignora q.m1.content.dlq que tiene 0)
    assert summary.dlq_messages == {"q.m4.experience.dlq": 2}

    # Solo incluye colas principales con 0 consumidores (excluye .dlq y .retry)
    assert summary.queues_without_consumers == ["q.m4.experience"]


def test_summarize_broker_metrics_detecta_alarmas_de_recursos():
    raw = (
        "rabbitmq_alarms_memory_used_watermark 1\n"
        "rabbitmq_alarms_free_disk_space_watermark 1\n"
    )
    summary = summarize_broker_metrics(raw)
    assert summary.memory_alarm is True
    assert summary.disk_alarm is True


def test_fetch_funciones_http_y_cli_con_mocks(monkeypatch, capsys):
    class FakeResponse:
        def __init__(self, text: str = "", json_data: dict | None = None):
            self.text = text
            self._json_data = json_data or {}

        def raise_for_status(self) -> None:
            return None

        def json(self) -> dict:
            return self._json_data

    def fake_get(url: str, params=None, timeout: float = 5.0):
        if url.endswith("/metrics"):
            return FakeResponse(text=SAMPLE_PROMETHEUS_PAYLOAD)
        if url.endswith("/api/v1/rules"):
            assert params == {"type": "alert"}
            return FakeResponse(
                json_data={
                    "status": "success",
                    "data": {"groups": [{"name": "pubtube_dlq_and_retries", "rules": []}]},
                }
            )
        if url.endswith("/api/v1/alerts"):
            return FakeResponse(
                json_data={
                    "status": "success",
                    "data": {
                        "alerts": [
                            {
                                "state": "firing",
                                "labels": {
                                    "alertname": "PubTubeDLQMessagesDetected",
                                    "severity": "critical",
                                    "queue": "q.m4.experience.dlq",
                                },
                                "annotations": {
                                    "summary": "Mensajes detectados en DLQ (q.m4.experience.dlq)"
                                },
                            }
                        ]
                    },
                }
            )
        raise AssertionError(f"URL no esperada: {url}")

    monkeypatch.setattr(httpx, "get", fake_get)

    assert build_broker_metrics_url("127.0.0.1", 15692) == "http://127.0.0.1:15692/metrics"
    assert build_prometheus_url("127.0.0.1", 9090, "/api/v1/alerts") == (
        "http://127.0.0.1:9090/api/v1/alerts"
    )

    summary = fetch_broker_metrics_summary(host="127.0.0.1", port=15692)
    assert summary.dlq_messages == {"q.m4.experience.dlq": 2}

    groups = fetch_prometheus_rules(host="127.0.0.1", port=9090)
    assert groups[0]["name"] == "pubtube_dlq_and_retries"

    alerts = fetch_prometheus_alerts(host="127.0.0.1", port=9090)
    assert alerts[0]["labels"]["alertname"] == "PubTubeDLQMessagesDetected"

    monkeypatch.setattr("sys.argv", ["broker_metrics.py"])
    rc = broker_metrics.main()
    assert rc == 0
    captured = capsys.readouterr().out
    assert "q.m4.experience.dlq: 2 mensaje(s)" in captured
    assert "[FIRING] PubTubeDLQMessagesDetected" in captured


# ─── Pruebas de integración (se ejecutan si Docker / servicios están activos) ─


def test_integracion_exporter_rabbitmq_expone_metricas_por_cola():
    try:
        summary = fetch_broker_metrics_summary(
            host=RABBITMQ_HOST,
            port=RABBITMQ_METRICS_PORT,
            timeout=3.0,
        )
    except httpx.HTTPError:
        pytest.skip(
            f"Exporter Prometheus de RabbitMQ no disponible en "
            f"{RABBITMQ_HOST}:{RABBITMQ_METRICS_PORT}"
        )

    expected_queues = {
        "q.m1.content",
        "q.m2.saga",
        "q.m2.event_store",
        "q.m3.publish",
        "q.m4.experience",
        "q.m4.notifications",
        "q.m2.saga.dlq",
        "q.m4.experience.dlq",
    }
    assert expected_queues <= set(summary.queues), (
        "El endpoint /metrics de RabbitMQ debe exponer métricas detalladas por cola "
        "(prometheus.return_per_object_metrics = true)."
    )


def test_integracion_mensaje_en_cola_dlq_se_refleja_en_exporter():
    try:
        fetch_broker_metrics_summary(
            host=RABBITMQ_HOST,
            port=RABBITMQ_METRICS_PORT,
            timeout=3.0,
        )
        credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
        connection = pika.BlockingConnection(
            pika.ConnectionParameters(
                host=RABBITMQ_HOST,
                port=RABBITMQ_PORT,
                credentials=credentials,
            )
        )
    except (httpx.HTTPError, pika.exceptions.AMQPConnectionError):
        pytest.skip("RabbitMQ o su exporter Prometheus no están disponibles.")

    temp_dlq = f"test.metrics.{uuid.uuid4().hex[:8]}.dlq"
    try:
        channel = connection.channel()
        channel.queue_declare(
            queue=temp_dlq,
            durable=False,
            exclusive=True,
            auto_delete=True,
        )
        channel.basic_publish(
            exchange="",
            routing_key=temp_dlq,
            body=b'{"probe":"dlq-metric-test"}',
        )

        # RabbitMQ actualiza las estadísticas internas cada ~5s por defecto.
        detected = False
        deadline = time.time() + 10.0
        while time.time() < deadline:
            summary = fetch_broker_metrics_summary(
                host=RABBITMQ_HOST,
                port=RABBITMQ_METRICS_PORT,
                timeout=3.0,
            )
            if summary.dlq_messages.get(temp_dlq, 0) >= 1:
                detected = True
                break
            time.sleep(1.0)

        assert detected, (
            f"La cola DLQ temporal '{temp_dlq}' con 1 mensaje no se reflejó en /metrics."
        )
    finally:
        connection.close()


def test_integracion_prometheus_carga_reglas_y_scrapea_rabbitmq():
    try:
        groups = fetch_prometheus_rules(
            host=PROMETHEUS_HOST,
            port=PROMETHEUS_PORT,
            timeout=3.0,
        )
    except httpx.HTTPError:
        pytest.skip(
            f"Servidor Prometheus no disponible en {PROMETHEUS_HOST}:{PROMETHEUS_PORT}"
        )

    loaded_alerts = {
        rule["name"]
        for group in groups
        for rule in group.get("rules", [])
        if rule.get("type") == "alerting"
    }
    assert "PubTubeDLQMessagesDetected" in loaded_alerts
    assert "PubTubeSagaWorkerDisconnected" in loaded_alerts
    assert "RabbitMQBrokerDown" in loaded_alerts

    for group in groups:
        for rule in group.get("rules", []):
            assert rule.get("health") == "ok", f"Regla con error en Prometheus: {rule}"
