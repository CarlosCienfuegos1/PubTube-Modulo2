# ADR 0007: Schema Registry Centralizado y Validación Dinámica

**Fecha:** 2026-12-20
**Estado:** Aprobado

## Contexto
El Módulo 2 ya valida la estructura fija del *envelope* (`schemas/event-envelope.json`, US-B2a) y sus pruebas de contrato base (US-X3b). Sin embargo, el campo `payload` permanece abierto (`"type": "object"`), por lo que cada módulo puede publicar o consumir datos malformados dentro del *payload* sin detección centralizada (`US-B9a`).

Se requiere incorporar un servicio ligero de **Schema Registry** desplegable en Docker Compose que permita registrar esquemas JSON Schema por tipo de evento (*subject*), consultar sus versiones y validar dinámicamente el *payload* desde el SDK cliente (`src/event_bus.py`) antes de publicar o consumir eventos.

## Decisión
1. **Servicio ligero interno en FastAPI + PostgreSQL:** en lugar de desplegar un stack externo pesado (ej. Confluent Schema Registry + Kafka), se implementa un servicio FastAPI propio (`src/schema_registry_api.py`) respaldado por PostgreSQL (`schema_registry_schemas` en `src/schema_registry_store.py`), reutilizando la base de datos y la imagen Docker ya existentes del Módulo 2.
2. **Estándar JSON Schema Draft 2020-12:** cada *subject* corresponde al `type` del evento (por ejemplo, `m1.video.uploaded`) y almacena versiones incrementales validadas con `jsonschema.Draft202012Validator`.
3. **API REST mínima y predecible:**
   - `GET /health`
   - `GET /subjects`
   - `GET /subjects/{subject}/versions`
   - `POST /subjects/{subject}/versions`
   - `GET /subjects/{subject}/versions/{version}` (`latest` o entero)
   - `POST /subjects/{subject}/validate`
4. **Cliente SDK y validación dinámica en `event_bus.py`:** se agrega `src/schema_registry_client.py` (`SchemaRegistryClient`). Cuando `SCHEMA_REGISTRY_ENABLED=true` (o cuando se inyecta un cliente explícito), `publish_envelope`/`publish_event` valida `envelope.payload` contra el esquema del `envelope.type` y `envelope.version` antes de abrir conexión a RabbitMQ, y `subscribe_events` valida antes de invocar el callback (enrutando los fallos a retry/DLQ).
5. **Compatibilidad con CI y adopción gradual:** `SCHEMA_REGISTRY_ENABLED` inicia en `false` por defecto para no romper el pipeline actual ni los entornos de los demás equipos que solo levantan `rabbitmq` y `postgres`. Con `SCHEMA_REGISTRY_STRICT=true`, un evento cuyo *subject* no esté registrado se rechaza cuando el registro está habilitado.

## Justificación
- Reutiliza FastAPI, `httpx`, `jsonschema` y PostgreSQL ya presentes en `requirements.txt` y `docker-compose.yml`, sin sumar nuevas dependencias externas.
- Permite pruebas unitarias rápidas en memoria mediante `InMemorySchemaRegistryStore` y `TestClient`, sin requerir infraestructura activa.
- Mantiene intactos los contratos y flujos existentes del Módulo 2 mientras habilita la evolución de esquemas en `US-B9b`.

## Consecuencias
- `docker compose up -d` levanta adicionalmente el contenedor `pubtube-schema-registry` en `http://127.0.0.1:8081`.
- Para activar la validación dinámica en tiempo de ejecución en productores/consumidores, debe definirse `SCHEMA_REGISTRY_ENABLED=true` y `SCHEMA_REGISTRY_URL=http://127.0.0.1:8081` (o `http://schema-registry:8081` dentro de la red Docker).
