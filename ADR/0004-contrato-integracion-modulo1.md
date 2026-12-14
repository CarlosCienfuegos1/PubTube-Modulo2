# ADR 0004: Contrato de Integración con el Módulo 1 (Publicadores)

**Fecha:** 2026-12-10
**Estado:** Aprobado — implementación pendiente en la topología y el envelope

## Contexto
El Módulo 1 (Gestión de Contenidos y Almacenamiento) mantiene hoy un stub de mensajería en memoria (`EventEmitter2`) y solicita reemplazarlo por un cliente AMQP real contra el broker del Módulo 2. Su uso actual presenta tres riesgos: escritura dual entre PostgreSQL y el bus, eventos con nombres sin prefijo de módulo (`video.uploaded`, `metadata.updated`, `video.published`) que no matchean ningún binding, y pérdida silenciosa de eventos cuando el broker falla después del commit.

El Módulo 1 no implementa broker, Event Store, sagas ni DLQ, y técnicamente usa NestJS/TypeScript, por lo que no puede reutilizar el SDK Python del Módulo 2.

## Decisión
Se acuerda el siguiente contrato de integración:

1. **Naming:** todos los eventos de M1 llevan prefijo `m1.` y la routing key es exactamente igual al campo `type` del envelope, sin sufijo de versión. Los nombres acordados son `m1.video.uploaded`, `m1.metadata.updated` y `m1.video.published`. No se mantienen alias sin prefijo.
2. **Topología:** el exchange `pubtube.events` (topic, durable) y todas las colas son propiedad de M2 y se aprovisionan con `rabbitmq/definitions.json`. M1 solo publica y consume; no declara colas.
3. **Envelope:** se mantienen los 8 campos actuales (`id`, `type`, `version`, `timestamp`, `correlationId`, `causationId`, `source`, `payload`). `id` y `correlationId` deben ser UUID; `id` se conserva entre reintentos; `causationId` es `null` cuando no existe evento padre; `source` es `module-1`.
4. **Consumo:** M1 consume `q.m1.content`, bindeada a `m3.publish.completed`, con ACK manual y la política de 3 entregas hacia `q.m1.content.dlq`.
5. **`m1.video.published`:** se formaliza como evento propio del cron de M1, pero **no se bindea a ninguna cola adicional**. Solo lo persiste el Event Store. No llega a M4 ni completa la saga.
6. **Consistencia:** la escritura dual se resuelve con un **outbox transaccional en M1**, en su propio PostgreSQL, con un relay que publica con confirms y conserva el `id` del evento. M2 no aloja el outbox de M1 ni expone un endpoint HTTP de publicación.
7. **Conectividad:** para desarrollo local se comparte el usuario administrador de M2 y `127.0.0.1:5672` (vhost `/`). Si M1 corre en contenedor, usará `host.docker.internal:5672`.
8. **Payloads (aditivos, versión 1):** `m1.video.uploaded` formaliza `sizeBytes` y `uploadedAt` y retira `sessionId`/`checksumSha256`; `m1.metadata.updated` agrega `status` y `description` opcionales; `m1.video.published` usa `contentId`, `youtubeUrl`, `publishedAt` y opcionalmente `youtubeVideoId`/`scheduledAt`.

## Justificación
1. **Evitar pérdida silenciosa:** con un exchange topic y sin `mandatory`, un evento sin prefijo se descarta sin error. Alinear routing key y `type` elimina la ambigüedad y permite auditar el flujo real.
2. **Respetar la topología existente:** las colas y bindings de M2 ya esperan `m1.*`; agregar alias legacy habría duplicado eventos y contaminado el `type` almacenado en el Event Store.
3. **No centralizar la escritura:** un endpoint HTTP de publicación en M2 habría acoplado todos los módulos a su disponibilidad. El outbox local es el patrón que M2 ya documenta y el único que garantiza atomicidad con la base de datos de cada módulo.
4. **Coherencia con el dominio:** la publicación efectiva en YouTube pertenece a M3. Formalizar `m1.video.published` solo para el cron de M1, sin bindings, evita que dos módulos notifiquen el mismo hecho.
5. **Simplicidad operativa:** compartir el admin y `localhost` reduce la fricción del entorno local; el aislamiento por módulo se posterga hasta que el proyecto salga de desarrollo.

## Consecuencias
- M1 debe cambiar todos sus `type`, corregir `causationId`, ajustar `source`, implementar el outbox y el consumidor de `q.m1.content`, y migrar sus 4 suites E2E.
- M2 debe corregir el conteo de `x-death`, el camino de fallo de la idempotencia, el replay de DLQ y endurecer el envelope antes de que M1 consuma.
- Las credenciales compartidas son solo para desarrollo: no hay aislamiento por módulo ni permisos mínimos.
- `m1.video.published` queda invisible para M4 y para la saga; si se necesita, requiere un binding nuevo y una actualización de este ADR.
- M2 no ofrece publicación por HTTP; la única vía es AMQP.
