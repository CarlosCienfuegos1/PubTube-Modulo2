# ADR 0005: Contrato de Integración con el Módulo 4 (Timeline y Notificaciones)

**Fecha:** 2026-12-13
**Estado:** Aprobado — implementación pendiente en la topología y la saga

## Contexto
El Módulo 4 (Experiencia y API Gateway) necesita consumir eventos para construir el timeline, persistir avisos y presentar el estado de las publicaciones. Su solicitud plantea cuatro exigencias: una cola propia que no compita con otros consumidores, un contrato seguro para la solicitud de notificación, una respuesta que la saga pueda correlacionar, y un mecanismo de recuperación tras estar desconectado.

El estado actual de M2 tiene tres brechas: `m2.notify.requested` no está bindeado a ninguna cola (por lo que la saga nunca completa y termina en rollback), el evento no incluye un identificador estable para deduplicar, y `m4.team.notified` está bindeado a la propia cola de M4, con riesgo de bucle. Además, el catálogo vigente de `m4.team.notified` incluye `recipients`, `subject` y `body`, datos que quedarían persistidos para siempre en el Event Store y expuestos por una API sin autenticación propia.

## Decisión
Se acuerda el siguiente contrato de integración:

1. **Dos colas para M4:** `q.m4.experience` para la proyección de timeline (`m1.video.uploaded`, `m1.metadata.updated`, `m3.publish.scheduled`, `m3.publish.completed`, `m3.publish.failed`) y `q.m4.notifications` para avisos (`m2.notify.requested`), cada una con su `.retry` y `.dlq`.
2. **Topología:** M2 crea las colas y bindings; M4 solo consume. Los argumentos de cola son los mismos que el resto de la topología (`x-dead-letter-exchange` a `pubtube.events.retry` con RK propia; retry con TTL 30000 y DLX default; DLQ sin argumentos). Se elimina `m4.team.notified` de `q.m4.experience`.
3. **Naming:** `type` es igual a la routing key, con prefijo. La solicitud de notificación es `m2.notify.requested`; no se acepta `notify.requested` ni un `type` corto con routing key larga.
4. **Solicitud de notificación:** la emite la saga de M2, únicamente ante `m3.publish.completed`. Incluye `notificationId` determinista (UUIDv5 de `correlationId + contentId + reason`), `contentId`, `reason`, `attempt` y el payload original de la publicación en `publication`, conservado en todos los reintentos y timeouts.
5. **Destinatario:** M4 resuelve el `recipientId` desde su propia fuente autorizada usando `contentId`. M2 no transporta destinatarios porque no es dueño de esa información ni puede validar su autenticidad.
6. **Respuesta de M4:** éxito mediante `m4.team.notified` con `notificationId`, `channel`, `recipientIds`, `status` y opcional `sentAt`; fallo mediante `m4.notify.failed` con `notificationId`, `reason`, `attempt` y `retryable`. Prohibido incluir PII (emails, asuntos, cuerpos). La saga valida que el `notificationId` coincida con el pendiente antes de completar.
7. **Historial:** se mantiene únicamente `GET /events/{correlationId}` (orden `received_at, id`), sin paginación ni filtros. La recuperación tras una desconexión se resuelve con las colas durables, no con el Event Store. La retención es indefinida.
8. **`m1.video.published`:** se mantiene sin binding adicional, en coherencia con el ADR-0004. El timeline de M4 usa `m3.publish.completed`.
9. **Operación:** el saga-worker se documenta como servicio de `docker-compose` que consume solo `q.m2.saga`; se agregan healthcheck y logging estructurado con `correlationId`, estado y `notificationId`.

## Justificación
1. **Aislamiento de fallos:** separar timeline y notificaciones evita que un fallo de envío bloquee la proyección visual y permite políticas de reintento y backlogs independientes.
2. **Deduplicación real:** un `notificationId` determinista y estable entre reintentos es la única forma de que M4 no envíe el aviso dos veces cuando la saga reemite el comando. El `id` del envelope no sirve porque cambia en cada reintento.
3. **Privacidad por diseño:** el Event Store recibe todos los eventos (`#`) y no tiene autenticación propia. Transportar solo IDs elimina la exposición de datos personales y reduce el impacto de una brecha.
4. **Autorización correcta:** el destinatario debe salir de la base de equipos de M4, no del payload de un evento, para que no pueda ser manipulado por un usuario.
5. **Mínimo acoplamiento:** no se agrega un endpoint paginado ni un servicio de historial; las colas durables ya garantizan la recuperación y evitan construir infraestructura que nadie consume.
6. **Coherencia entre contratos:** mantener `m1.video.published` sin binding respeta lo acordado con M1 y evita duplicar notificaciones de publicación.

## Consecuencias
- M2 debe crear `q.m4.notifications` con sus derivadas, bindear `m2.notify.requested`, quitar el self-binding de `m4.team.notified`, generar el `notificationId`, persistir y validar el pendiente en `saga_instances`, y conservar el payload original en los reintentos.
- M2 debe corregir antes de la prueba conjunta el conteo de `x-death`, el replay de DLQ y el camino de fallo de la idempotencia; sin eso, los casos negativos del contrato no se cumplen.
- M4 debe deduplicar por `notificationId`, resolver destinatarios desde su propia base, persistir el aviso antes de responder y no incluir PII en los eventos.
- No habrá consulta masiva de historial: si M4 necesita reconstruir su timeline, deberá mantener su propia proyección o solicitar un ADR nuevo con un endpoint paginado.
- La saga depende funcionalmente del consumidor de M4: mientras `q.m4.notifications` no tenga consumidor, toda saga termina en `FAILED` tras el timeout.
- Quedan pendientes de M4 el catálogo de `channel`, la decisión sobre notificaciones de fallo (`publish.failed`) y el nombre del consumidor; `publishId` depende de que M3 lo agregue a `m3.publish.completed`.

## Enmienda (2026-12-20) — Entrega directa de eventos de M3 a `q.m4.notifications`
- **Cambio de topología:** además de `m2.notify.requested`, la cola `q.m4.notifications` queda enlazada directamente a `m3.publish.completed` y `m3.publish.failed` tanto en `rabbitmq/definitions.json` como en `src/setup_rabbitmq.py`.
- **Motivo:** permitir que M4 notifique publicaciones completadas o fallidas incluso cuando `module2-saga-worker` no está activo en producción (en `docker-compose.prod.yml` se mantiene bajo `profiles: [saga]`).
- **Sin duplicados:** para publicaciones completadas, M4 y la saga de M2 calculan el mismo `notificationId` determinista (`UUIDv5` de `correlationId:contentId:publish.completed`), por lo que recibir ambos eventos no genera avisos duplicados.
- **Convención de `type` de M3:** en la integración real, M3 publica `type: "publish.*"` con routing key `m3.publish.*` (documentado en `DPMod3-2026-dev/app/infra/events/routing.py`). La saga de M2 normaliza dichos eventos según su routing key (rama independiente `fix/saga-normalize-m3-events`).
