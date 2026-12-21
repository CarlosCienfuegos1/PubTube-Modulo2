# ADR 0009: Compatibilidad del Envelope v2 de M1

**Fecha:** 2026-12-20
**Estado:** Aprobado

## Contexto

El Módulo 1 (Contenidos) pasó a publicar `m1.video.uploaded` y
`m1.metadata.updated` con `version: 2` en el envelope e incluye `payload.ownerId`
(UUID de cuenta verificado por M1). El Módulo 2 validaba **todo** envelope contra
un único contrato v1 (`schemas/event-envelope.json`) con `"version": {"const": 1}`,
por lo que rechazaba los eventos v2 con «1 was expected». El consumidor del Event
Store los enrutaba a retry y, a los 3 intentos, a `q.m2.event_store.dlq`.

El Schema Registry (`ADR 0007`, `ADR 0008`) valida el `payload` por subject y
versión, pero el SDK consulta `version = envelope.version`; sin los contratos
registrados, un subject no resuelto se rechaza en modo estricto.

## Decisión

1. **Validación del envelope por tipo y versión.** `src/contract_validation.py`
   selecciona el contrato con una tabla `(type, version)`:
   - `version: 1` → contrato genérico v1 (sin cambios).
   - `m1.video.uploaded` y `m1.metadata.updated` con `version: 2` → contratos
     específicos en `schemas/events/*.v2.json`, que exigen `payload.contentId` y
     `payload.ownerId` (string no vacío).
   - Cualquier otra combinación cae al contrato v1 y se rechaza, preservando la
     validación de versiones no soportadas y mensajes inválidos.
2. **Contratos de payload en el Schema Registry.** Se añaden
   `schemas/payloads/{m1.video.uploaded,m1.metadata.updated}.{v1,v2}.json` y un
   seed idempotente `src/schema_seed.py` que registra el catálogo completo:
   - los dos subjects de M1 con v1 y v2 y política `FORWARD`;
   - el resto de subjects del catálogo con un v1 permisivo.
3. **Política FORWARD en los subjects de M1.** v2 añade un campo `required`
   (`ownerId`), lo que no es BACKWARD pero sí FORWARD: un consumidor v1 (con
   `additionalProperties: true`) sigue leyendo los eventos v2, y v1 permanece
   permisivo para no rechazar el replay de eventos v1 históricos.
4. **Persistencia sin cambios.** El Event Store ya guarda `version` y `payload`
   (JSONB, con `ownerId`) y confirma el mensaje tras el `COMMIT` o al detectar un
   duplicado; no se modifica.
5. **Recuperación de la DLQ.** Se documenta el reproceso de los eventos v2 que ya
   quedaron en `q.m2.event_store.dlq` mediante `dlq_inspector.py --reprocess` y su
   verificación por `GET /events/{correlationId}`.

## Justificación

- Resuelve el fallo real (el `const` de versión) sin alterar el contrato v1 ni el
  de los demás módulos (M2, M3, M4 siguen publicando/consumiendo v1).
- La selección explícita por tipo y versión mantiene la puerta cerrada a versiones
  no soportadas.
- Sembrar el catálogo completo evita que habilitar el Schema Registry en modo
  estricto enrute a DLQ los eventos de M2/M3/M4 y las publicaciones de la Saga.
- Los esquemas permisivos para el resto de subjects priorizan «no rechazar
  eventos válidos» y pueden endurecerse en el futuro.

## Consecuencias

- Si M1 sube más tipos a v2, hay que añadirlos a la tabla de `contract_validation`
  y a `schema_seed`.
- Con el Schema Registry en estricto es obligatorio ejecutar `schema_seed.py`
  tras el despliegue (o mantener `SCHEMA_REGISTRY_STRICT=false`).
- Los eventos v2 sin `ownerId` se consideran inválidos y se enrutan a DLQ.
