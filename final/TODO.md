# TODO — Mejoras y pendientes

> Estado del roadmap: Fases 1–10 implementadas; deuda declarada: batería de carga 10/50/200 agentes.

## Pruebas (deuda prioritaria)
- [ ] Tests de **carga** automatizados: N agentes simulados variando intervalo (p. ej.
      10 / 50 / 200 agentes) y medir throughput, latencia y descartes.
- [ ] Tests de **recuperación** automatizados: matar/levantar `worker`, `redis`, `postgres`,
      agente y verificar reconexión, reentrega y ausencia de pérdida/duplicados.
- [ ] Tests de integración end-to-end con `docker-compose` (Redis real).

## Robustez
- [ ] Backoff configurable y jitter en la reconexión del agente.
- [ ] Heartbeat/timeout finos y métricas de liveness por agente.
- [ ] Reintentos acotados y bitácora de fallos en `persist_metric`.
- [ ] Shutdown ordenado (señales, cierre de colas, `join()` de procesos, sentinelas).

## Seguridad
- [ ] **TLS/mTLS** entre agente y servidor.
- [ ] Token por agente / rotación; rate-limit de autenticación.
- [ ] Dashboard sin exponer el token en el navegador (proxy/front).

## Persistencia y escalabilidad
- [ ] Política de retención por tabla y mantenimiento periódico (índices/`VACUUM`).
- [ ] Agregaciones precalculadas (rollups por minuto/hora) para consultas del dashboard.
- [ ] Evaluar particionado por fecha en `metrics` si el volumen crece.

## Control adaptativo
- [ ] Reglas **multimétrica** (CPU/RAM/disco) configurables.
- [ ] Control **server-driven** por presupuesto de datos/backpressure global.
- [ ] Sintonizar umbrales/tempos con datos reales.

## API y visualización
- [ ] WebSocket/SSE para métricas en vivo.
- [ ] Autenticación/roles en la API.
- [ ] Dashboard con filtros por agente/rango y alertas.
- [ ] Endpoint de exportación (CSV/JSON).

## Operación
- [ ] Métricas internas del propio sistema (self-monitoring) y alertas.
- [ ] Logging estructurado (JSON) y niveles por componente.
- [ ] CI (lint + tests) y versionado del protocolo.
- [ ] Documentar límites (máx. agentes, tasas) y capacidad recomendada.
