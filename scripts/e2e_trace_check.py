"""E2E de trazabilidad: publica flujos de eventos y consulta sus trazas por M4.

Simula el flujo de eventos que dispara la UI (carga -> metadatos -> programación)
publicando en RabbitMQ con el SDK del Módulo 2, y luego consulta cada traza a
través del Gateway del Módulo 4 con autorización JWT.

Requisitos:
  - RabbitMQ y PostgreSQL levantados (`docker compose up -d`).
  - Consumidor del Event Store corriendo (`python src/event_store_consumer.py`)
    o cualquier instancia que persista en el mismo Event Store.
  - Gateway de M4 disponible con autorización habilitada: el JWT debe tener
    `kind: "user"` (o `role: "user"`) y un `sub`; además M4 debe tener
    `GATEWAY_EVENT_OWNER_CONTRACT_ENABLED=true` con sources confiables
    `module-1,module-3` (los flujos publican `payload.ownerId = sub`).

Uso:
  python scripts/e2e_trace_check.py --gateway-url http://127.0.0.1:8000 --token "$JWT"
  M4_GATEWAY_URL=http://127.0.0.1:8000 M4_JWT_TOKEN="$JWT" python scripts/e2e_trace_check.py

Variables opcionales:
  M4_TRACE_PATH: plantilla del endpoint de traza en el Gateway
                 (por defecto `/api/events/{correlationId}`).
"""
from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import time
import uuid
from pathlib import Path
from typing import Any

import httpx

ROOT = Path(__file__).resolve().parent.parent
SRC_PATH = ROOT / "src"
if str(SRC_PATH) not in sys.path:
    sys.path.insert(0, str(SRC_PATH))

from event_bus import publish_event  # noqa: E402
from envelope import EventEnvelope  # noqa: E402


class E2EError(RuntimeError):
    """Error funcional del E2E (autorización, timeout, traza incompleta)."""


DEFAULT_TRACE_PATH = "/api/events/{correlationId}"
EXPECTED_FLOW_TYPES = {
    "m1.video.uploaded",
    "m1.metadata.updated",
    "m3.publish.scheduled",
}


def token_subject(token: str) -> str:
    """Extrae `sub` del JWT (sin verificar firma) para usarlo como ownerId.

    El Gateway de M4 autoriza la traza solo si cada evento proviene de un
    `source` confiable y su `payload.ownerId` coincide con el sujeto del JWT.
    """
    try:
        segment = token.split(".")[1]
        segment += "=" * (-len(segment) % 4)
        claims = json.loads(
            base64.urlsafe_b64decode(segment.encode("ascii")).decode("utf-8")
        )
    except Exception as exc:
        raise E2EError(
            "M4_JWT_TOKEN no tiene formato JWT válido; no se puede determinar el "
            "ownerId para la prueba E2E."
        ) from exc

    subject = claims.get("sub") if isinstance(claims, dict) else None
    if not isinstance(subject, str) or not subject.strip():
        raise E2EError("El JWT de M4 no contiene un claim 'sub' utilizable como ownerId.")
    return subject.strip()


def publish_ui_flow(
    correlation_id: str,
    content_id: str,
    owner_id: str,
) -> list[EventEnvelope]:
    """Publica la secuencia de eventos equivalente a un flujo de UI.

    Cada payload incluye `ownerId` (sujeto del JWT) para que la política de
    autorización del Gateway de M4 pueda filtrar la traza por usuario.
    """
    return [
        publish_event(
            routing_key="m1.video.uploaded",
            correlation_id=correlation_id,
            source="module-1",
            payload={
                "contentId": content_id,
                "checksum": f"checksum-{content_id}",
                "storageUrl": f"https://storage.invalid/{content_id}.mp4",
                "ownerId": owner_id,
            },
        ),
        publish_event(
            routing_key="m1.metadata.updated",
            correlation_id=correlation_id,
            source="module-1",
            payload={
                "contentId": content_id,
                "version": 1,
                "title": f"E2E {content_id}",
                "tags": ["e2e"],
                "visibility": "public",
                "ownerId": owner_id,
            },
        ),
        publish_event(
            routing_key="m3.publish.scheduled",
            correlation_id=correlation_id,
            source="module-3",
            payload={
                "contentId": content_id,
                "scheduleAt": "2026-12-31T10:00:00Z",
                "timezone": "UTC",
                "ownerId": owner_id,
            },
        ),
    ]


def _trace_url(
    gateway_url: str,
    path_template: str,
    correlation_id: str,
) -> str:
    base = gateway_url.rstrip("/")
    path = path_template.format(correlationId=correlation_id)
    if not path.startswith("/"):
        path = "/" + path
    return base + path


def wait_for_trace(
    client: httpx.Client,
    *,
    gateway_url: str,
    token: str,
    correlation_id: str,
    path_template: str = DEFAULT_TRACE_PATH,
    timeout_seconds: float = 15.0,
) -> dict[str, Any]:
    """Consulta la traza por M4 reintentando mientras el evento se persiste."""
    url = _trace_url(gateway_url, path_template, correlation_id)
    headers = {"Authorization": f"Bearer {token}"}
    deadline = time.monotonic() + timeout_seconds
    last_detail = "sin respuesta"

    while time.monotonic() < deadline:
        try:
            response = client.get(url, headers=headers)
        except httpx.HTTPError as exc:
            last_detail = f"error HTTP: {exc}"
            time.sleep(0.2)
            continue

        if response.status_code == 200:
            data = response.json()
            if data.get("correlationId") != correlation_id:
                raise E2EError(
                    f"Traza con correlationId inesperado: {data.get('correlationId')!r} "
                    f"(esperado {correlation_id!r})"
                )
            return data

        if response.status_code in (401, 403):
            raise E2EError(
                f"M4 rechazó la autorización (HTTP {response.status_code}) en {url}. "
                "Verifica que la autorización esté habilitada y que el token sea válido."
            )
        if response.status_code == 400:
            raise E2EError(
                f"M4 rechazó el correlationId como inválido (HTTP 400) en {url}: "
                f"{response.text}"
            )

        last_detail = f"HTTP {response.status_code}: {response.text[:200]}"
        time.sleep(0.2)

    raise E2EError(
        f"Timeout ({timeout_seconds}s) esperando traza {correlation_id} en {url}. "
        f"Último resultado: {last_detail}"
    )


def run_e2e(
    *,
    gateway_url: str,
    token: str,
    flows: int = 2,
    timeout_seconds: float = 15.0,
    path_template: str = DEFAULT_TRACE_PATH,
) -> list[dict[str, Any]]:
    """Publica `flows` flujos, consulta todas sus trazas y valida el contenido."""
    if flows < 2:
        raise ValueError("Se requieren al menos 2 flujos para probar que uno no bloquea al siguiente.")
    owner_id = token_subject(token)

    flow_correlations: list[tuple[str, str]] = []
    # 1) Publicar los flujos seguidos (como lo haría la UI/backend).
    for index in range(flows):
        correlation_id = str(uuid.uuid4())
        content_id = f"e2e-video-{index + 1}-{uuid.uuid4().hex[:8]}"
        publish_ui_flow(correlation_id, content_id, owner_id)
        flow_correlations.append((correlation_id, content_id))

    # 2) Consultar cada traza a través de M4 (con autorización JWT).
    traces: list[dict[str, Any]] = []
    with httpx.Client(timeout=5.0) as client:
        for correlation_id, _content_id in flow_correlations:
            trace = wait_for_trace(
                client,
                gateway_url=gateway_url,
                token=token,
                correlation_id=correlation_id,
                path_template=path_template,
                timeout_seconds=timeout_seconds,
            )
            events = trace.get("events") or []
            found_types = {event.get("type") for event in events}
            missing = EXPECTED_FLOW_TYPES - found_types
            if missing:
                raise E2EError(
                    f"Traza {correlation_id} incompleta: faltan tipos {sorted(missing)}. "
                    f"Recibidos: {sorted(t for t in found_types if t)}"
                )
            traces.append(trace)
    return traces


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="E2E: publica flujos de eventos y consulta trazas a través de M4"
    )
    parser.add_argument(
        "--gateway-url",
        default=os.getenv("M4_GATEWAY_URL", ""),
        help="URL base del Gateway de M4 (o variable M4_GATEWAY_URL)",
    )
    parser.add_argument(
        "--token",
        default=os.getenv("M4_JWT_TOKEN", ""),
        help="JWT de autorización para M4 (o variable M4_JWT_TOKEN)",
    )
    parser.add_argument("--flows", type=int, default=2, help="Cantidad de flujos (mínimo 2)")
    parser.add_argument(
        "--timeout",
        type=float,
        default=15.0,
        help="Timeout en segundos por cada traza",
    )
    parser.add_argument(
        "--path-template",
        default=os.getenv("M4_TRACE_PATH", DEFAULT_TRACE_PATH),
        help=f"Plantilla del endpoint de traza (default: {DEFAULT_TRACE_PATH})",
    )
    args = parser.parse_args(argv)

    if not args.gateway_url or not args.token:
        print(
            "Falta M4_GATEWAY_URL y/o M4_JWT_TOKEN (o --gateway-url / --token). "
            "El E2E a través de M4 requiere que su autorización esté habilitada.",
            file=sys.stderr,
        )
        return 2

    try:
        traces = run_e2e(
            gateway_url=args.gateway_url,
            token=args.token,
            flows=args.flows,
            timeout_seconds=args.timeout,
            path_template=args.path_template,
        )
    except (E2EError, ValueError) as exc:
        print(f"[ERROR] {exc}", file=sys.stderr)
        return 1

    for trace in traces:
        types = [event.get("type") for event in trace.get("events", [])]
        print(f"[OK] correlationId={trace['correlationId']} eventos={len(types)}: {types}")
    print(f"[OK] E2E completado: {len(traces)} flujos consultados a través de M4.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
