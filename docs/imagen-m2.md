# Publicación y verificación de la imagen M2

El workflow [Module and Gateway integration](../.github/workflows/module-gateway-ci.yml)
publica desde un push a `CarlosCienfuegos1/PubTube-Modulo2:develop` después de
`saga-tests` (unitarias, integración y E2E) y `gateway-integration` (suite completa,
build y smoke a través del Gateway). Publica un índice candidato en GHCR por
digest y lo descarga en runners nativos `linux/amd64` y `linux/arm64`. Ambos
comprueban la plataforma y las etiquetas OCI `org.opencontainers.image.source`
y `org.opencontainers.image.revision`. Esta última contiene el SHA completo de
Git (`github.sha`).

La referencia de M4 es `ghcr.io/carloscienfuegos1/pubtube-modulo2:develop`.
CI actualiza ese tag solo después de que ambos smokes pasen. Las promociones se
serializan y, dentro de la sección serializada, se compara el SHA de la
ejecución con la punta de `develop`. El resumen de la promoción registra el SHA
y el digest del índice multiarch. Para reproducir una versión o revertir a ella,
usar `ghcr.io/carloscienfuegos1/pubtube-modulo2@sha256:…` y conservar el artefacto
referenciado en GHCR. El SHA permite identificar el código y el digest fija el
contenido de la imagen.

## Integración con Compose de M4

| Servicio de M4 | Arranque | Dependencias |
| --- | --- | --- |
| `module2-api` | CMD de la imagen, Uvicorn en `0.0.0.0`, con `PORT=8002` en M4 | PostgreSQL para consultas y configuración de RabbitMQ compartida. Gateway usa `http://module2-api:8002`. |
| `module2-event-store` | `sh -c "python src/setup_rabbitmq.py && exec python src/event_store_consumer.py"` | RabbitMQ y PostgreSQL saludables. Inicializa la topología y el esquema y consume `q.m2.event_store`. |
| `module2-saga-worker` | `python src/saga_worker.py`, perfil opcional `saga` | RabbitMQ, PostgreSQL y titularidad confirmada de `q.m2.saga`. Sus pruebas se ejecutan en el CI previo a la publicación. |

Ambos servicios activos deben usar el mismo digest. En el Compose de M4, el
tag `develop` permite a WUD detectar el cambio de digest para la API y el Event
Store. El timer de DEV documentado por M4 comprueba revisiones OCI para sus
propios servicios (`gateway`, `dashboard-api` y `notifications-service`).
El despliegue permanente de M2 sigue bajo responsabilidad de M4.

### Variables de entorno

| Variables | Valor o requisito en M4 |
| --- | --- |
| `PORT` | `8002` para la API. El CMD usa `8000` si falta. |
| `RABBITMQ_HOST`, `RABBITMQ_PORT` | `rabbitmq`, `5672`. |
| `RABBITMQ_USER`, `RABBITMQ_PASS` | Credenciales del broker con permisos para declarar la topología y operar sobre las colas del Event Store en el vhost configurado por el cliente (`/`). |
| `POSTGRES_HOST`, `POSTGRES_PORT` | `module2-db`, `5432`. |
| `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD` | Base y credenciales del Event Store. El consumidor necesita crear la tabla y los índices cuando falten, y escribir eventos. La API necesita leerlos. |
| `SAGA_STEP_TIMEOUT_SECONDS`, `SAGA_MAX_STEP_RETRIES` | Opcionales para el perfil Saga, con valores predeterminados de 300 segundos y 2 intentos adicionales. |

M4 suministra las credenciales mediante `env_file`. Requiere acceso de lectura a
GHCR según la visibilidad del paquete. Los jobs de publicación necesitan que
GHCR conceda escritura al `GITHUB_TOKEN` de M2. El healthcheck de la API es
`GET /health`, con HTTP 200 y cuerpo `{"status":"ok"}`. Por Gateway se usa
`/api/events/health` con la autenticación configurada en M4. La consulta
`GET /api/events/{correlationId}` comprueba acceso a los datos. El consumidor
se verifica con una operación de persistencia y lectura porque carece de
servidor HTTP.

La configuración se verificó contra la revisión `f2c3b77` de M4.
[Compose](https://github.com/TilinInsano312/PubTube-Mod4/blob/f2c3b77bd320c3785bf2104a0243657e83873a67/docker-compose.prod.yml) ·
[CD de DEV](https://github.com/TilinInsano312/PubTube-Mod4/blob/f2c3b77bd320c3785bf2104a0243657e83873a67/deploy/dev/cd.md).

## Verificar una publicación

Desde un checkout de M2 con Docker, Buildx y Compose v2, copiar el SHA y
el digest esperado del resumen del workflow. Repetir para `amd64` y `arm64`
en un host de la arquitectura correspondiente.

```sh
image=ghcr.io/carloscienfuegos1/pubtube-modulo2
export M2_REVISION='<SHA completo de Git>'
digest='sha256:<digest del índice verificado>'
export M2_ARCH=amd64
export M2_SOURCE=https://github.com/CarlosCienfuegos1/PubTube-Modulo2
export M2_IMAGE_REF="$image@$digest"

docker buildx imagetools inspect "$image:develop"
docker buildx imagetools inspect "$M2_IMAGE_REF"
docker pull --platform "linux/$M2_ARCH" "$M2_IMAGE_REF"
bash .github/ci/smoke-image.sh
```

Si se está verificando la publicación vigente, el digest de `:develop` debe
coincidir con el esperado. El smoke usa RabbitMQ y PostgreSQL efímeros en una
red interna sin puertos publicados. Ejecuta el CMD de la API y el comando del
consumidor de M4, publica un evento `ci.image.smoke` solo en ese broker y
comprueba que la API devuelve el mismo evento desde PostgreSQL. Al salir,
Compose elimina los contenedores, la red y los volúmenes de ese proyecto de CI.

## Migración y recuperación del Event Store

- Conservar los volúmenes de PostgreSQL y RabbitMQ de M4 (`module2-pg-data` y
  `module2-rabbitmq-data` en el Compose revisado). En una base nueva,
  `event_store_consumer.py` ejecuta el DDL idempotente de
  [`event_store.py`](../src/event_store.py) para crear `events` y sus índices.
  Esperar que termine esa inicialización antes de validar consultas.
- Cambiar el esquema de una base existente requiere una migración explícita.
  Antes de actualizar, registrar el digest de ambos servicios, realizar un
  backup consistente de PostgreSQL con `pg_dump -Fc` y comprobar la
  restauración en una base aislada con `pg_restore --exit-on-error`. Coordinar
  la migración con el consumidor y ensayar la convivencia con el digest
  anterior si se requiere rollback de imagen.
- Para revertir una versión con esquema compatible, fijar ambos servicios al
  digest anterior desde M4, conservar los volúmenes y verificar arranque del
  consumidor, salud HTTP y una consulta conocida. Para recuperar datos,
  detener las escrituras del consumidor y restaurar un backup validado.
  Conciliar eventos posteriores al backup con las fuentes de replay
  disponibles antes de reanudar. RabbitMQ conserva entregas pendientes según
  su persistencia y retención. Los eventos ya confirmados requieren una fuente
  histórica si se perdieron del Event Store. La unicidad por ID permite
  reentregar sin duplicar la fila.
