# PubTube - Módulo 2 (Núcleo Pub/Sub y Orquestación)

Este repositorio contiene la implementación del **Módulo 2** para la plataforma PubTube, cuyo objetivo es actuar como el *backbone* de mensajería y orquestar el flujo de eventos entre todos los módulos del sistema (M1, M3 y M4).

[Publicación de la imagen M2, verificación e integración con M4](docs/imagen-m2.md).

## Responsabilidades del Módulo
- Proveer el broker de mensajería asincrónica garantizando el desacoplamiento.
- Manejar entregas confiables (DLQ, reintentos).
- Orquestar la saga de publicación (programado → publicado → notificado).
- Establecer y hacer cumplir el formato del *Envelope* de evento versionado.
- Mantener el **Event Store**: persistencia de todos los eventos del sistema en PostgreSQL, para auditoría y trazabilidad por `correlationId`.

## Stack Tecnológico
Según el ADR-0001, la arquitectura base utiliza:
- **Python 3** (Librerías principales: `pika`, `pydantic`, `python-dotenv`, `psycopg`)
- **RabbitMQ 4.x** (Broker de mensajería con soporte para AMQP 0-9-1)
- **PostgreSQL 16** (Persistencia del Event Store)
- **Docker & Docker Compose** (Para levantar la infraestructura localmente de manera aislada)

## Requisitos Previos
1. Tener [Docker Desktop](https://www.docker.com/products/docker-desktop/) instalado y en ejecución.
2. Tener Python (3.9+) instalado en tu sistema.

## Configuración y Despliegue Local

### 1. Configuración de Variables de Entorno
Copia el archivo de ejemplo para crear tu configuración local con las credenciales:
```bash
cp .env.example .env
```
Abre el archivo `.env` que se acaba de crear y reemplaza los valores de `RABBITMQ_USER`, `RABBITMQ_PASS`, `POSTGRES_USER`, `POSTGRES_PASSWORD` y `POSTGRES_DB` por las credenciales que desees usar. El archivo `.env` está ignorado por git para evitar filtrar contraseñas.

> **Nota (Windows):** si tienes problemas de conexión a `localhost` (por ejemplo, la conexión a Postgres se queda "colgada"), reemplaza `RABBITMQ_HOST` y `POSTGRES_HOST` por `127.0.0.1` en tu `.env`. Esto evita que la resolución de `localhost` intente primero IPv6 (`::1`), que Docker Desktop no expone.

> **M1 ejecutándose en un contenedor separado:** si M1 está en Docker pero RabbitMQ y PostgreSQL se publican desde este proyecto hacia el host, configura sus hosts como `host.docker.internal` (puertos `5672` y `5432`). `localhost` dentro del contenedor apunta al propio contenedor. Si M1 comparte la red de este `docker compose`, utiliza los nombres de servicio `rabbitmq` y `postgres`.

### 2. Levantar la Infraestructura (RabbitMQ + PostgreSQL + Saga Worker + Prometheus)
Inicia los contenedores en segundo plano:
```bash
docker compose up -d
```
Esto levanta los servicios del módulo:
- **RabbitMQ**: interfaz de administración (Management UI) en `http://127.0.0.1:15672` y exporter nativo de métricas Prometheus en `http://127.0.0.1:15692/metrics`.
- **PostgreSQL**: expuesto en `127.0.0.1:5432`, con la base de datos definida en `POSTGRES_DB`.
- **Saga Worker**: consumidor y scheduler de timeouts de la cola `q.m2.saga`.
- **Prometheus**: servidor de métricas y evaluación de alertas del broker en `http://127.0.0.1:9090` (`http://127.0.0.1:9090/alerts`).

Verifica que todos los servicios estén saludables:
```bash
docker compose ps
```
Las filas deben mostrar `healthy`, no solo `running`.

### 3. Instalar Dependencias de Python
Se recomienda crear un entorno virtual para no ensuciar el sistema:
```bash
python -m venv venv
# Activar en Windows PowerShell
.\venv\Scripts\Activate.ps1
# Instalar dependencias (incluye pytest y psycopg)
pip install -r requirements.txt
```

### 4. Configurar Exchanges y Colas
Al iniciar RabbitMQ mediante Docker Compose (`docker compose up -d`), el broker **carga automáticamente la infraestructura y topología** desde `rabbitmq/definitions.json`.

Si deseas verificar o declarar los exchanges y colas programáticamente mediante Python, puedes ejecutar:
```bash
python src/setup_rabbitmq.py
```

El esquema de la base de datos del Event Store (tabla `events`) se crea automáticamente la primera vez que corre `src/event_store_consumer.py` (ver paso 6) — no requiere un script de setup aparte.

### 5. Ejecutar Pruebas
Puedes ejecutar la suite completa de pruebas unitarias y de integración (requiere RabbitMQ y PostgreSQL levantados para que corran también las de integración; si no están disponibles, esas se saltan automáticamente):
```bash
python -m pytest tests/ -v
```

### 6. Probar el Flujo Completo (Pub/Sub + Event Store)
Disponemos de scripts para simular el paso de mensajes y su persistencia:

- **Terminal 1** — deja corriendo el Event Store, que escucha TODOS los eventos del sistema (cola `q.m2.event_store`, bindeada a `#`) y los persiste en PostgreSQL:
  ```bash
  python src/event_store_consumer.py
  ```
- **Terminal 2** — levanta el suscriptor de demo del Módulo 4 (cola `q.m4.experience`):
  ```bash
  python src/demo_subscriber.py
  ```
- **Terminal 3** — publica un evento de ejemplo (`m1.video.uploaded`):
  ```bash
  python src/demo_publisher.py
  ```

Deberías ver el evento aparecer tanto en la Terminal 1 (confirmación de persistencia) como en la Terminal 2 (recepción por el consumidor de M4).

Para consultar directamente lo que quedó guardado en el Event Store:
```bash
docker exec -it pubtube-postgres psql -U <tu_usuario_postgres> -d <tu_db>
```
```sql
SELECT type, correlation_id, received_at FROM events ORDER BY received_at;
```

## Saga de publicación (US-B7)

La Saga se implementa en los siguientes componentes:

```text
src/
  saga.py                 # estados, transiciones, historial y compensación
  saga_store.py           # persistencia PostgreSQL en saga_instances
  saga_orchestrator.py    # coordinación de eventos y publicación de comandos
  saga_worker.py          # consumidor RabbitMQ y scheduler de timeouts
tests/
  test_saga.py
  test_saga_integration.py
```

El worker consume `q.m2.saga` y conserva el `correlationId` del envelope en
todas las transiciones y eventos derivados. El flujo es:

`m3.publish.scheduled` -> `m2.publish.execute` ->
`m3.publish.completed` -> `m2.notify.requested` ->
`m4.team.notified` -> `COMPLETED`.

Un `m3.publish.failed` reintenta `m2.publish.execute`; un `m4.notify.failed`
o un timeout reintenta el paso de notificación. Al agotar los intentos, la Saga
publica `m2.publish.rollback` y pasa a `FAILED`. El timeout por paso se configura con
`SAGA_STEP_TIMEOUT_SECONDS` (por defecto, 300 segundos). Los fallos
transitorios y timeouts reintentan cada paso hasta `SAGA_MAX_STEP_RETRIES`
(por defecto, 2); luego se emite el rollback. La tabla
`saga_instances` se crea automáticamente al iniciar el worker; contiene el
estado actual, deadline, contenido, el payload original de `m3.publish.completed`,
el `pending_notification_id`, intentos y el historial JSONB de transiciones.

La Saga genera `notificationId` con UUIDv5 de forma determinista a partir de
`correlationId`, `contentId` y `publish.completed`. Todos los reintentos y
timeouts reutilizan ese mismo ID y el payload original de publicación. M4 debe
copiar `notificationId` en `m4.team.notified` o `m4.notify.failed`; una respuesta
con un ID distinto se ignora.

Para levantar el worker junto con las dependencias:

```bash
docker compose up -d
docker compose logs -f saga-worker
```

## Arquitectura de Mensajería y Catálogo de Eventos

### Convención de Routing Keys
Todas las routing keys del sistema siguen estrictamente la convención jerárquica:
> `<módulo>.<entidad>.<evento>`

* **`<módulo>`**: Módulo emisor del evento (`m1`, `m2`, `m3`, `m4`).
* **`<entidad>`**: Entidad de negocio afectada (`video`, `metadata`, `publish`, `team`).
* **`<evento>`**: Acción en participio pasado (`uploaded`, `updated`, `scheduled`, `completed`, `failed`, `notified`).


### Catálogo Oficial de Eventos

| Evento (Routing Key) | Emisor (Publicador) | Payload Principal (Campos Clave) | Consumidores Principales | Descripción de Negocio |
| :--- | :---: | :--- | :---: | :--- |
| **`m1.video.uploaded`** | M1 (Contenidos) | `contentId, checksum, storageUrl`; opcionales: `sizeBytes, uploadedAt, status, description` | M2 (Event Store), M4 (Panel UX) | Se emite cuando un nuevo video ha sido subido e ingresado con éxito en el object storage. |
| **`m1.video.published`** | M1 (Contenidos) | `contentId` y metadatos de publicación | M2 (Event Store) | Se conserva en el historial; solo llega al Event Store mediante el binding `#`, no tiene binding a una cola de consumidor. |
| **`m1.metadata.updated`** | M1 (Contenidos) | `contentId, version, title, tags, visibility` | M2 (Event Store), M3 (Scheduler), M4 (Panel UX) | Se emite al modificar los metadatos de un video, gatillando el registro de tareas en el planificador. |
| **`m3.publish.scheduled`** | M3 (Publicación) | `contentId, scheduleAt, timezone` | M2 (Event Store), M4 (Panel UX) | Se emite cuando se ha planificado exitosamente una fecha y hora de salida de video. |
| **`m3.publish.completed`** | M3 (Publicación) | `contentId, youtubeVideoId, publishedAt` | M2 (Event Store y Saga), M1 (Contenidos), M4 (Panel UX) | Se emite inmediatamente después de que el video es publicado en la API oficial de YouTube. |
| **`m3.publish.failed`** | M3 (Publicación) | `contentId, errorCode, attempt, reason` | M2 (Event Store y Saga), M4 (Panel UX) | Informa un fallo de publicación que procesa la Saga. |
| **`m2.publish.execute`** | M2 (Saga) | `contentId` y datos del paso de publicación; en reintentos incluye `attempt` y `retry` | M3 (`q.m3.publish`) | Comando para ejecutar o reintentar la publicación. |
| **`m2.notify.requested`** | M2 (Saga) | `notificationId, contentId, reason, attempt, publication` | M4 (`q.m4.notifications`) | Solicita notificar la publicación completada. `reason` vale `publish.completed`; el ID y `publication` se conservan en reintentos. |
| **`m2.publish.rollback`** | M2 (Saga) | `contentId, failedState, reason` | M1 (`q.m1.content`) | Comando de compensación publicado al agotarse los reintentos de la Saga. |
| **`m4.team.notified`** | M4 (Experiencia) | `notificationId` y, opcionalmente, `contentId, reason, attempt, status` | M2 (Event Store y Saga) | Confirma el envío. No incluye `recipients`, `subject` ni `body`. |
| **`m4.notify.failed`** | M4 (Experiencia) | `notificationId` y datos del fallo | M2 (Event Store y Saga) | Informa que no se pudo enviar la notificación; la Saga valida el ID antes de reintentar. |

En `m1.video.uploaded`, `sizeBytes`, `uploadedAt`, `status` y `description`
son campos opcionales del payload; `contentId` identifica el contenido.

### Topología de Colas por Consumidor y Bindings

El broker dispone del Exchange principal de tipo **Topic** denominado **`pubtube.events`** (durable). Cada consumidor posee su propia cola dedicada vinculada mediante bindings específicos:

| Cola (Buzón de Consumidor) | Consumidor | Eventos Vinculados (Bindings) | Propósito de Integración |
| :--- | :---: | :--- | :--- |
| **`q.m1.content`** | Módulo 1 | `m3.publish.completed`, `m2.publish.rollback` | Actualizar el contenido tras publicar y ejecutar compensaciones de Saga. |
| **`q.m3.publish`** | Módulo 3 | `m1.metadata.updated`, `m2.publish.execute` | Disparar la planificación o ejecutar el comando de publicación de la Saga. |
| **`q.m4.experience`** | Módulo 4 | `m1.video.uploaded`<br>`m1.metadata.updated`<br>`m3.publish.scheduled`<br>`m3.publish.completed`<br>`m3.publish.failed` | Actualizar el estado visual en el panel de usuario/equipo. |
| **`q.m4.notifications`** | Módulo 4 | `m2.notify.requested` | Enviar las notificaciones solicitadas por la Saga; cuenta con sus propias colas retry y DLQ. |
| **`q.m2.saga`** | Módulo 2 | `m3.publish.scheduled`, `m3.publish.completed`, `m3.publish.failed`, `m4.team.notified`, `m4.notify.failed` | Orquestar estados, reintentos y compensaciones. |
| **`q.m2.event_store`** | Módulo 2 | `#` *(todos los eventos)* | Auditoría global y almacenamiento histórico de eventos. |

El evento `m1.video.published` no tiene binding a `q.m1.content` ni a otras
colas de negocio: queda registrado únicamente en `q.m2.event_store` por el
binding global `#`.

## Contratos OpenAPI y eventos

La especificación estable de la API está en [`docs/openapi.json`](docs/openapi.json) y
describe `GET /events`, `GET /events/{correlationId}`, sus respuestas y los estados
`200`, `400`, `404` y `500`. `correlationId` debe ser un UUID válido; un valor
malformado se rechaza con HTTP `400` antes de consultar la base de datos. FastAPI también expone la especificación generada en
`/openapi.json` al ejecutar la API.

El contrato JSON Schema del envelope v1 está en
[`schemas/event-envelope.json`](schemas/event-envelope.json). Tanto
`publish_event` como el consumidor validan el envelope completo antes de publicar o
entregar el evento al callback. `id`, `type`, `version`, `timestamp`,
`correlationId`, `source` y `payload` son obligatorios; `id`, `correlationId` y
`causationId` (si existe) deben tener formato UUID.

La validación del envelope se selecciona por **tipo y versión**:

- `version: 1` usa el contrato genérico v1 para todos los tipos.
- `m1.video.uploaded` y `m1.metadata.updated` aceptan además `version: 2`, con su
  contrato específico en [`schemas/events/`](schemas/events), que exige
  `payload.contentId` y `payload.ownerId` (string no vacío).
- Cualquier otra combinación (tipo sin v2 o versión no soportada) se rechaza.

Para ejecutar solo la suite de contratos localmente:

```bash
python -m pytest tests/test_contracts.py -v
```

La misma suite se ejecuta automáticamente en GitHub Actions después de instalar
`requirements.txt`.

### Schema Registry centralizado y contratos de payload

El registro centralizado (ver [`ADR/0007`](ADR/0007-schema-registry-centralizado.md) y
[`ADR/0008`](ADR/0008-evolucion-compatibilidad-esquemas.md)) valida el `payload` de
cada evento contra el esquema del subject y la versión que consulta el SDK
(`envelope.version`). Con `SCHEMA_REGISTRY_ENABLED=true` y
`SCHEMA_REGISTRY_STRICT=true`, todo subject que circule debe estar registrado o el
evento se enruta a retry/DLQ. Siembra el catálogo completo con:

```bash
python src/schema_seed.py
```

El seed es idempotente y registra:

- `m1.video.uploaded` y `m1.metadata.updated`: v1 (permisivo) y v2 (exige
  `ownerId`), con política `FORWARD` (v2 añade un campo requerido).
- El resto del catálogo (`m1.video.published`, `m3.publish.*`, `m2.publish.*`,
  `m4.*`): un v1 permisivo para no rechazar eventos válidos en modo estricto.

Los contratos de payload viven en [`schemas/payloads/`](schemas/payloads).

### Recuperación de eventos v2 en la DLQ

Si M1 publicó eventos `version: 2` antes de desplegar el soporte de M2, quedaron en
la DLQ del Event Store tras agotar los 3 intentos. Para recuperarlos:

1. Despliega M2 con el soporte v2 y asegura que el Event Store esté corriendo
   (`python src/event_store_consumer.py`). Si usas el Schema Registry en estricto,
   ejecuta antes `python src/schema_seed.py`.
2. Reprocesa la DLQ del Event Store:
   ```bash
   python src/dlq_inspector.py q.m2.event_store --reprocess
   ```
   El inspector republica cada mensaje en `pubtube.events` con la routing key
   original (`envelope.type`); el Event Store lo persiste y la PK `events.id`
   garantiza idempotencia.
3. Verifica la recuperación:
   ```bash
   curl http://127.0.0.1:8000/events/<correlationId>
   ```
   Los eventos deben aparecer con `version: 2` y `payload.ownerId` presentes.

Las copias en `q.m4.experience.dlq` y `q.m3.publish.dlq` pertenecen a M4 y M3; el
reproceso re-difunde a todos los bindings de `pubtube.events`, así que sus
consumidores procesan el evento (la idempotencia evita duplicados) y las copias
restantes pueden purgarse tras verificar.

## Event Store (Persistencia en PostgreSQL)

El Event Store persiste **todos** los eventos que circulan por `pubtube.events` en la tabla `events`, con el siguiente esquema:

| Columna | Tipo | Descripción |
| :--- | :--- | :--- |
| `id` | `UUID` (PK) | Identificador único del evento (del Envelope). Garantiza idempotencia: un evento con el mismo `id` no se duplica. |
| `type` | `TEXT` | Tipo de evento (ej. `m1.video.uploaded`). |
| `version` | `INTEGER` | Versión del esquema del evento. |
| `timestamp` | `TEXT` | Timestamp ISO-8601 de creación del evento (según el Envelope). |
| `correlation_id` | `UUID` | ID de correlación, para trazar un flujo/saga completo. |
| `causation_id` | `UUID` (nullable) | ID del evento que causó la emisión de este. |
| `source` | `TEXT` | Módulo de origen. |
| `routing_key` | `TEXT` | Routing key con la que se publicó el evento. |
| `payload` | `JSONB` | Cuerpo del evento. |
| `received_at` | `TIMESTAMPTZ` | Timestamp real de cuándo el Event Store lo persistió (no confundir con `timestamp`, que es de creación). |

El consumidor (`src/event_store_consumer.py`) utiliza el bucle de reconexión del SDK y declara la topología al iniciar. Ante un fallo, el mensaje se mueve a retry o a DLQ según la política común descrita a continuación.

### Confirmación (ACK), idempotencia y apagado del consumidor

- `event_store_consumer.py` usa `subscribe_events(..., idempotent=False)` porque la idempotencia real la garantiza la PK `events.id` con `INSERT ... ON CONFLICT (id) DO NOTHING`. Si el mismo evento se reentrega, `insert_event` retorna `False` y no se duplica la fila.
- En **modo directo** (`idempotent=False`), el SDK confirma el mensaje con `basic_ack` **solo después** de que el callback retorna sin excepción. Para el Event Store eso significa: después del `COMMIT` del `INSERT` o después de detectar un duplicado ya persistido. Con `prefetch_count=1`, no confirmar bloqueaba la cola y dejaba los siguientes mensajes en `ready`.
- Si el callback lanza una excepción (por ejemplo, PostgreSQL temporalmente caído), el SDK publica la copia en `.retry` o `.dlq` según la política y recién entonces confirma el original. Si la publicación de la copia falla, reencola el original (`basic_nack(requeue=True)`) para no perderlo.
- `subscribe_events(..., manual_ack=True)` existe para consumidores avanzados que quieran controlar ellos mismos ACK/NACK: desactiva el middleware de idempotencia y el SDK deja de confirmar/enrutar automáticamente. En ese modo el callback es responsable de todo. Con el valor por defecto (`manual_ack=False`) **no** se debe llamar `basic_ack` dentro del callback.
- `subscribe_events(..., stop_event=evento)` permite detener el consumidor de forma ordenada desde otro hilo (útil en pruebas y apagado controlado): cancela el consumo, cierra canal/conexión y retorna.
- Diagnóstico: si en RabbitMQ Management la cola `q.m2.event_store` muestra mensajes `unacked`, reinicia el consumidor; los mensajes volverán a entregarse y la PK evita duplicados. Si quedan mensajes en `.dlq`, se reprocesan con `dlq_inspector.py` una vez recuperada la base.

### DLQ, reintentos e inspección

RabbitMQ declara un exchange de retry (`pubtube.events.retry`) y un exchange DLQ (`pubtube.events.dlq`). Cada cola principal tiene una cola `.retry` durable con TTL máximo de 30 segundos y una cola `.dlq` durable. Esta regla es agnóstica al lenguaje y al SDK, y debe replicarse igual en cualquier consumidor (incluido M1 en Node.js):

1. Para una cola principal `Q`, calcula `deliveryAttempt`: si el mensaje trae la cabecera `x-pubtube-delivery-attempt`, usa ese entero (1 = primera entrega); si no la trae (mensajes de otros productores o versiones previas), usa `1 + suma(x-death.count)` de **todas** las entradas de `x-death` cuyo `queue` sea `Q` o `Q.retry`. No se debe contar solo la entrada más reciente ni solo la cola principal. La cabecera propia es necesaria porque RabbitMQ 4 reinicia el conteo de `x-death` cuando la copia se republica desde el consumidor y vuelve a expirar desde `.retry`.
2. Si el intento es menor que `3`, publica la copia a `pubtube.events.retry` con routing key `Q`, agregando/actualizando `x-pubtube-delivery-attempt = deliveryAttempt + 1`. La cola `Q.retry` la retiene según el TTL (la demora solicitada por mensaje crece exponencialmente desde 1 s y queda limitada por 30 s) y luego la devuelve a `Q` mediante el exchange por defecto.
3. Si el intento es `3` o mayor, publica a `pubtube.events.dlq` con routing key `Q`.
4. Publica de forma durable y obligatoria con publisher confirms. Solo después de que RabbitMQ confirme que la copia quedó enrutada se confirma (`ACK`) el mensaje original. Si la publicación no se confirma o no tiene destino, el original no se confirma.

Esta cuenta incluye las muertes tanto en `Q` como en `Q.retry` cuando se usa el respaldo por `x-death`; los contadores pueden estar en entradas distintas de `x-death`. Cada cola oficial (incluida `q.m4.notifications`) tiene su propia pareja `.retry`/`.dlq`; la misma regla se aplica a `q.m1.content`.

Para registrar fallos críticos y revisar mensajes:
```bash
python src/dlq_inspector.py q.m4.experience
```

Para reprocesarlos manualmente hacia `pubtube.events`, se usa `envelope.type` o el header `x-original-routing-key` (nunca el routing key de entrega de la DLQ):
```bash
python src/dlq_inspector.py q.m4.experience --reprocess
```

También pueden inspeccionarse y publicarse desde la pestaña **Queues** de RabbitMQ Management (`http://127.0.0.1:15672`). El inspector confirma el mensaje de la DLQ solo después de confirmar el replay; si el envelope es inválido, conserva el mensaje en la DLQ. Al cambiar una cola existente a esta topología, recrea el volumen de RabbitMQ (`docker compose down -v`) antes de levantarlo de nuevo, porque RabbitMQ no permite modificar argumentos de una cola ya creada.

## Observabilidad del Broker: Exporter Prometheus y Alertas (US-B8)

El Módulo 2 expone métricas detalladas por cola mediante el plugin oficial `rabbitmq_prometheus` y evalúa reglas de alerta declarativas en Prometheus (ver [`ADR/0006-metricas-prometheus-alertas-broker.md`](ADR/0006-metricas-prometheus-alertas-broker.md)):

- **Exporter de RabbitMQ**: `http://127.0.0.1:15692/metrics` (`prometheus.return_per_object_metrics = true`).
- **UI y estado de alertas en Prometheus**: `http://127.0.0.1:9090/alerts` y `http://127.0.0.1:9090/targets`.
- **Inspector CLI de métricas y alertas**:
  ```bash
  python src/broker_metrics.py
  ```

### Catálogo de Reglas de Alerta (`prometheus/alert_rules.yml`)

| Alerta | Severidad | Condición PromQL (resumen) | Qué detecta |
| :--- | :---: | :--- | :--- |
| **`RabbitMQBrokerDown`** | `critical` | `up{job="rabbitmq"} == 0` (`15s`) | Caída o inaccesibilidad del broker RabbitMQ. |
| **`RabbitMQMemoryAlarmActive`** | `critical` | `rabbitmq_alarms_memory_used_watermark > 0` (`30s`) | Umbral de RAM superado (publicadores bloqueados). |
| **`RabbitMQDiskSpaceAlarmActive`** | `critical` | `rabbitmq_alarms_free_disk_space_watermark > 0` (`30s`) | Límite de disco libre alcanzado (publicadores bloqueados). |
| **`PubTubeDLQMessagesDetected`** | `critical` | `rabbitmq_queue_messages{queue=~".*\\.dlq$"} > 0` (`5s`) | Eventos que agotaron sus 3 intentos y cayeron en alguna `.dlq`. |
| **`PubTubeRetryQueueAccumulation`** | `warning` | `rabbitmq_queue_messages{queue=~".*\\.retry$"} > 10` (`30s`) | Acumulación de mensajes en colas de backoff exponencial. |
| **`PubTubeSagaWorkerDisconnected`** | `critical` | `rabbitmq_queue_consumers{queue="q.m2.saga"} == 0` (`15s`) | Caída o desconexión del servicio `saga-worker`. |
| **`PubTubeQueueMessagesWithoutConsumer`** | `warning` | `messages_ready > 0 and consumers == 0` (`30s`) | Eventos en espera en una cola principal cuyo consumidor cayó. |
| **`PubTubeQueueHighBacklog`** | `warning` | `rabbitmq_queue_messages_ready > 100` (`1m`) | Cuello de botella en el procesamiento de una cola principal. |
| **`PubTubeUnackedMessagesStuck`** | `warning` | `rabbitmq_queue_messages_unacked > 20` (`1m`) | Mensajes retenidos sin `ACK` por consumidores bloqueados. |

### Cómo demostrar las alertas en vivo (Resiliencia)
1. **Simular caída de consumidor crítico**:
   ```bash
   docker compose stop saga-worker
   # Tras ~15-20 segundos, verificar alerta PubTubeSagaWorkerDisconnected en FIRING:
   python src/broker_metrics.py
   # Restaurar el consumidor:
   docker compose start saga-worker
   ```
2. **Verificar suite de pruebas de métricas y alertas**:
   ```bash
   python -m pytest tests/test_broker_metrics.py -v
   ```

## Pruebas de integración y E2E

Con RabbitMQ y PostgreSQL levantados (`docker compose up -d`):

```bash
# Unitarias del ACK en modo directo, manual_ack y stop_event
python -m pytest tests/test_event_bus.py -v

# Integración real del Event Store (se salta si no hay RabbitMQ/PostgreSQL)
python -m pytest tests/test_event_store_integration.py -v

# Suite completa
python -m pytest tests/ -v
```

Pruebas opcionales:

- **Caída real de PostgreSQL** (pausa/reanuda el servicio `postgres` de Docker Compose durante el test):
  ```bash
  RUN_POSTGRES_OUTAGE_TEST=1 python -m pytest tests/test_event_store_integration.py -k postgres_outage -v
  ```
- **E2E a través del Gateway de M4 con autorización JWT** (se salta si faltan las variables o si M4 aún no tiene autorización). Publica dos flujos de eventos y consulta cada traza por `GET {M4_GATEWAY_URL}/api/events/{correlationId}`:
  ```bash
  M4_GATEWAY_URL=http://127.0.0.1:8000 M4_JWT_TOKEN="<jwt>" \
    python -m pytest tests/test_e2e_traceability_gateway.py -v
  ```
  El Gateway de M4 debe tener habilitada su política de propiedad de eventos y el JWT debe ser de un usuario (`kind: "user"` o `role: "user"`). Los flujos publican `payload.ownerId = sub` (claim del JWT) para que M4 autorice cada traza:
  ```bash
  # Variables del contenedor de M4 (no de M2)
  GATEWAY_EVENT_OWNER_CONTRACT_ENABLED=true
  GATEWAY_EVENT_OWNER_TRUSTED_SOURCES=module-1,module-3
  ```
  Con variables definidas, un 401/403 de M4 hace fallar el E2E (no se salta). El mismo flujo puede ejecutarse manualmente para la demo:
  ```bash
  M4_GATEWAY_URL=http://127.0.0.1:8000 M4_JWT_TOKEN="<jwt>" \
    python scripts/e2e_trace_check.py --flows 2
  ```
  Si faltan `M4_GATEWAY_URL`/`M4_JWT_TOKEN`, el test E2E se salta con un mensaje explícito; la parte de M2 (persistencia, ACK y consulta directa por `/events/{correlationId}` y `/api/events/{correlationId}`) queda cubierta por las pruebas de integración.

## Estructura del Proyecto
- `src/event_bus.py`: **SDK interno de pub/sub** con reconexión automática (US-B1b).
- `src/envelope.py`: Modelo y validación del `EventEnvelope` versionado (US-B2a).
- `src/broker_metrics.py`: Cliente e inspector CLI de métricas Prometheus y alertas del broker (US-B8).
- `src/config.py`: Carga de credenciales y puertos desde `.env`.
- `src/demo_publisher.py`: Ejemplo de publicación usando el SDK.
- `src/demo_subscriber.py`: Ejemplo de suscripción usando el SDK.
- `src/setup_rabbitmq.py`: Script declarativo de topología (Exchanges, Colas, Bindings).
- `rabbitmq/`: Definiciones de infraestructura (`definitions.json`, `enabled_plugins`, `rabbitmq.conf`, `entrypoint.sh`).
- `prometheus/`: Configuración de scraping (`prometheus.yml`) y reglas de alerta del broker (`alert_rules.yml`).
- `schemas/`: JSON Schema oficial del `EventEnvelope` v1 y los contratos v2 por
  tipo (`schemas/events/`), además de los contratos de payload del Schema Registry
  (`schemas/payloads/`).
- `src/schema_seed.py`: registro idempotente de los contratos de payload del catálogo en el Schema Registry.
- `docs/openapi.json`: contrato OpenAPI para los endpoints de Event Store.
- `scripts/e2e_trace_check.py`: verificación E2E de flujos y trazas a través de M4.
- `tests/`: Batería de pruebas unitarias, de integración, de contrato y E2E.
- `ADR/`: Architecture Decision Records con el historial de decisiones técnicas tomadas.
- `ROLES.md`: Definición del equipo Scrum encargado de este módulo.
- `docker-compose.yml`: Definición de los servicios de contenedores requeridos.
