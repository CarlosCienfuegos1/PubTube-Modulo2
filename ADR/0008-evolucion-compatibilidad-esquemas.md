# ADR 0008: Evolución y Compatibilidad de Esquemas en el Schema Registry

**Fecha:** 2026-12-20
**Estado:** Aprobado

## Contexto
Con el Schema Registry centralizado operativo (`ADR 0007`, `US-B9a`), es necesario evitar que la evolución de un evento (ej. `v1` -> `v2`) rompa consumidores existentes que todavía no se han actualizado (`US-B9b`).

## Decisión
Se extiende el Schema Registry con un motor declarativo de compatibilidad (`src/schema_compatibility.py`) y configuración persistente por *subject*:

1. **Políticas soportadas:**
   - `BACKWARD` (por defecto): un consumidor con el esquema nuevo puede leer eventos producidos con el esquema anterior (no se permiten campos `required` nuevos sin `default`, cambios incompatibles de tipo ni cerrar `additionalProperties` a `false`).
   - `FORWARD`: un consumidor con el esquema anterior puede leer eventos producidos con el esquema nuevo (no se pueden eliminar propiedades que eran `required`, cambiar sus tipos de forma incompatible ni agregar propiedades si la versión previa tenía `additionalProperties: false`).
   - `FULL`: exige compatibilidad simultánea en ambas direcciones.
   - `NONE`: desactiva la verificación para cambios explícitamente disruptivos.
2. **Persistencia de política por *subject*:** se agrega la tabla `schema_registry_config` (`subject`, `compatibility`, `updated_at`) en `PostgresSchemaRegistryStore` y su equivalente en `InMemorySchemaRegistryStore`.
3. **Endpoints de compatibilidad:**
   - `GET /config/{subject}`: consulta la política vigente (por defecto `BACKWARD`).
   - `PUT /config/{subject}`: actualiza la política del *subject*.
   - `POST /subjects/{subject}/compatibility`: evalúa en modo *dry-run* si un esquema candidato es compatible contra una versión previa.
   - `POST /subjects/{subject}/versions`: bloquea con `HTTP 409 Conflict` cualquier evolución que viole la política configurada, devolviendo la lista detallada de `issues`.
4. **Cliente SDK (`src/schema_registry_client.py`):** incorpora `get_compatibility`, `set_compatibility`, `check_compatibility` y la excepción `SchemaCompatibilityClientError` para respuestas `409`.

## Justificación
- Permite agregar campos opcionales en `v2` manteniendo intacta la versión `v1` y garantizando que un evento `v2` pueda ser procesado por consumidores diseñados para `v1`.
- Protege las actualizaciones directamente en el punto de registro, evitando despliegues silenciosos con contratos rotos.
- Mantiene el servicio ligero y sin dependencias externas adicionales.

## Consecuencias
- Todo registro de una versión `>= 2` sobre un *subject* pasa automáticamente por el chequeo de compatibilidad configurado.
- Cuando se requiera un cambio incompatible intencional, el equipo debe cambiar temporalmente la política a `NONE` o publicar bajo un nuevo *subject*.
