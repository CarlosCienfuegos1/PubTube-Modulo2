# ADR 0006: Exporter de Métricas Prometheus y Reglas de Alerta del Broker

**Fecha:** 2026-12-19
**Estado:** Aprobado

## Contexto
El Módulo 2 requiere instrumentar la observabilidad del backbone de mensajería y definir alertas automáticas ante degradaciones operativas (`US-B8`): caída del broker, entrada de eventos en colas Dead-Letter (`.dlq`), desconexión de consumidores críticos (como `saga-worker`), acumulación anormal en colas de reintento o principales, y alarmas de recursos (memoria y disco).

Actualmente RabbitMQ opera únicamente con la interfaz web de administración (`:15672`), lo que obliga a inspeccionar las colas de forma manual y no ofrece series temporales en formato estándar `/metrics` ni evaluación continua de umbrales de fallo. Además, la solución debe iniciar de manera completamente declarativa con `docker compose up`, no romper los jobs del pipeline de CI que levantan solo `rabbitmq` y `postgres`, y respetar la frontera con el Módulo 4 (`US-D7`), que es responsable de los dashboards globales y del despacho externo de notificaciones.

## Decisión
Se acuerda la siguiente arquitectura de observabilidad para el broker:

1. **Exporter nativo de RabbitMQ:** se habilita de forma declarativa el plugin oficial `rabbitmq_prometheus` mediante el archivo versionado `rabbitmq/enabled_plugins` (`[rabbitmq_management,rabbitmq_prometheus].`), descartando el uso de contenedores externos como `kbudde/rabbitmq-exporter`.
2. **Métricas desagregadas por cola:** en `rabbitmq/rabbitmq.conf` se fija `prometheus.tcp.port = 15692` y `prometheus.return_per_object_metrics = true`, exponiendo en `/metrics` las métricas individuales con etiqueta `queue` para las 18 colas de `definitions.json` (principales, `.retry` y `.dlq`).
3. **Servidor Prometheus local:** se incorpora el servicio `prometheus` (`prom/prometheus:v2.55.1`, puerto `9090`) en `docker-compose.yml` con volumen persistente `prometheus_data`, *healthcheck* sobre `/-/healthy` e intervalo de *scrape* y evaluación de `5s` hacia `rabbitmq:15692/metrics`.
4. **Catálogo declarativo de alertas:** se definen 9 reglas en `prometheus/alert_rules.yml` agrupadas en disponibilidad/recursos (`RabbitMQBrokerDown`, `RabbitMQMemoryAlarmActive`, `RabbitMQDiskSpaceAlarmActive`), DLQ/reintentos (`PubTubeDLQMessagesDetected`, `PubTubeRetryQueueAccumulation`) y consumidores/throughput (`PubTubeSagaWorkerDisconnected`, `PubTubeQueueMessagesWithoutConsumer`, `PubTubeQueueHighBacklog`, `PubTubeUnackedMessagesStuck`).
5. **Detección sin falsos positivos en entorno aislado:** `PubTubeSagaWorkerDisconnected` vigila permanentemente `q.m2.saga` (cuyo consumidor corre dentro del propio `docker-compose.yml`), mientras que `PubTubeQueueMessagesWithoutConsumer` alerta en las demás colas principales solo cuando existen mensajes listos acumulados (`messages_ready > 0`) con `0` consumidores conectados.
6. **Exclusión de Alertmanager:** no se despliega Alertmanager en el Módulo 2; Prometheus evalúa y expone el estado de las alertas (`inactive`, `pending`, `firing`) en su interfaz web y en `/api/v1/alerts`, complementado por el cliente e inspector CLI `src/broker_metrics.py`.

## Justificación
1. **Menor complejidad y latencia:** el plugin nativo `rabbitmq_prometheus` viene integrado en RabbitMQ 4.0.9 y lee las métricas directamente desde el runtime Erlang, evitando mantener un contenedor sidecar adicional, inyectarle credenciales administrativas y penalizar la Management API con polling JSON.
2. **Granularidad acorde al dominio:** activar `return_per_object_metrics` sobre una topología acotada de 18 colas tiene un costo despreciable de CPU y memoria, y es indispensable para distinguir qué cola `.dlq` recibió mensajes fallidos o qué consumidor específico cayó.
3. **Frontera limpia entre módulos:** evaluar las reglas PromQL en Prometheus sin acoplar Alertmanager cumple la responsabilidad de alertas del broker en M2 sin duplicar los canales de notificación externa (email/webhook) que pertenecen al Módulo 4.
4. **Compatibilidad con CI y clon limpio:** mantener el exporter dentro del propio contenedor `rabbitmq` permite que el pipeline actual verifique `:15692/metrics` sin alterar su topología de arranque, mientras que `docker compose up -d` levanta el stack completo con reglas activas desde el segundo cero.

## Consecuencias
- Todo entorno que actualice esta configuración debe recrear el contenedor `rabbitmq` (`docker compose up -d --force-recreate rabbitmq`) para montar `enabled_plugins`, el nuevo `rabbitmq.conf` y el puerto `15692`.
- El endpoint `:15692/metrics` queda disponible para ser *scrapeado* tanto por el Prometheus local del Módulo 2 como por la infraestructura de observabilidad integrada del Módulo 4.
- Las alertas se consultan vía Prometheus (`http://127.0.0.1:9090/alerts`, `/api/v1/alerts`) o ejecutando `python src/broker_metrics.py`; no se envían correos ni webhooks desde este módulo.
- Si en el futuro el sistema escalara a miles de colas dinámicas, deberá desactivarse `prometheus.return_per_object_metrics` y migrar el *scrape* al endpoint selectivo `/metrics/detailed`.
