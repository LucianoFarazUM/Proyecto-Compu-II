# Decisiones de diseño

Cada decisión incluye la elección y su justificación. Son las decisiones acordadas para
la implementación del proyecto.

## D1. Celery+Redis como cola de tareas distribuidas
**Decisión:** Celery + Redis es la **cola de tareas distribuidas** que procesa las
métricas (validación, normalización, agregaciones y persistencia). El `multiprocessing`
se reserva para el **plano de control** vía `multiprocessing.Queue`.

**Por qué:** cumple la consigna de *cola de tareas distribuidas* (escalable a otros
hosts) y, a la vez, conserva un uso **genuino de IPC** donde tiene sentido: los comandos
del gestor adaptativo hacia el proceso que es dueño del socket. Un solo mecanismo por
concepto → fácil de justificar en el oral.

**Consecuencias:** los workers Celery son *stateless*; el estado vive en el gestor
adaptativo. Los workers son escalables horizontalmente.

## D2. Persistencia en Postgres (sin escritor único dedicado)
**Decisión:** usar **Postgres** como base de datos. Las tareas Celery (`process_metric`,
`persist_event`, `update_agent_state`, `purge`) escriben en Postgres desde workers
normales (cola `tasks`), escalables.

**Por qué:** Postgres maneja concurrencia (MVCC/locks) correctamente. Esto elimina la
complejidad artificial que exigía SQLite (un solo escritor, cola `persistence`,
`concurrency=1`, PRAGMAs WAL y volumen compartido). La idempotencia se garantiza con
restricción única y `ON CONFLICT DO NOTHING`.

**Consecuencias / cuidados:**
- Idempotencia con `UNIQUE(agent_id, session_id, seq)` + `INSERT ... ON CONFLICT DO NOTHING`.
- `persist_event` y `update_agent_state` siguen existiendo como tareas Celery (las publica
  el hilo publisher del receptor, para no tocar DB desde el event loop) y van a la misma
  cola `tasks`.
- El receptor **no** llama `.delay()` ni toca la DB: entrega al **hilo publicador**.
- La purga se ejecuta como comando manual (`telemetry purge --days N`) o cron; **no** se
  usa Celery Beat.

## D3. Gestor Adaptativo como proceso local + IPC
**Decisión:** proceso `multiprocessing` separado en el host del servidor, creado con
contexto **`spawn`** (evita `fork` con el event loop y los hilos ya activos). Entrada por
**Redis pub/sub** (`processed_metrics` y `control_override`); salida por `mp.Queue`
(comandos) y entrada de estado por otra `mp.Queue` (resultados), correlacionadas por
`command_id`.

**Por qué:** concentra el **estado** (histéresis/orden) en un único dueño, aísla fallos
del event loop y usa IPC OS-level porque el socket lo posee el receptor.

**Cuidado clave:** el receptor drena la cola con un **hilo notifier** +
`loop.call_soon_threadsafe`, nunca `queue.get()` en el loop.

**Historial de control:** el gestor encola `persist_event.delay(...)` (routing a la cola
`tasks`) para `control`, `ack`, `timeout`, `deferred` y `threshold`, para que el dashboard
muestre el historial completo. Corre en su propio proceso (sin event loop), así que no
bloquea al receptor.

## D4. Protocolo NDJSON + heartbeat
**Decisión:** un objeto JSON por línea (`\n`), UTF-8, con **límite de línea** y
validación. Catálogo: `hello`, `hello_ack`, `metric`, `heartbeat`, `control`, `ack`,
`error`. Timestamps en epoch ms UTC. Cada ejecución del agente tiene un `session_id`
(UUID) y `seq` monotónico **por sesión** (así un reinicio con `seq` en 0 no colisiona con
la sesión anterior). El `session_id` se genera **al iniciar el proceso**; en una reconexión
TCP se mantiene y `seq` **no** se reinicia (solo se reinicia con el proceso, que genera un
`session_id` nuevo).

**Por qué:** TCP es un flujo de bytes sin límites de mensaje; NDJSON da framing simple y
legible. El `heartbeat` resuelve liveness de forma explícita.

**Cuidados:** línea inválida → `error` + log sin tumbar el servidor; versión `v:1`
rechaza incompatibles; rate-limit por agente.

## D5. Control adaptativo CPU-only con histéresis
**Decisión:** `NORMAL (10s) ↔ INTENSIVO (1s)`. Promover si CPU > 90 % **sostenido**;
volver si CPU < 75 % **durante** `recover_sustain` y se cumplió `min_dwell`. Salvaguarda
`max_intensive_agents`.

**Por qué:** la histéresis evita oscilación; el sostenimiento evita picos aislados; el
tope evita el efecto avalancha (muestrear más rápido justo cuando la CPU está saturada
agrega carga).

**Cuidados:** los valores son iniciales y se validan experimentalmente; el agente usa
muestreo no bloqueante.

## D6. Backpressure: bounded + prioridad
**Decisión:** dos clases. Control/heartbeat con **prioridad** (nunca se descartan; los
heartbeat se atienden inline y el control va por `mp.Queue`). Métricas **droppable/
coalescable** con `queue.Queue(maxsize)` (thread-safe) + rate-limit token-bucket. El
**hilo publicador** mantiene dos colas: `events_q` (prioritaria, no descartable) para
eventos/estado y `metrics_q` (acotada/droppable) para métricas; **todo** `.delay()` del
receptor ocurre en ese hilo (nunca en `session.py` ni en el event loop). El gestor, en su
propio proceso, también llama `.delay()` para persistir su historial de control sin afectar
el loop del receptor.

**Por qué:** evita bloqueo indefinido y crecimiento sin control; la saturación de
métricas no afecta la señal de vida ni el control. El receptor puede forzar subir el
intervalo cuando la profundidad global supera el umbral.

**No bloquear el event loop:** el receptor **nunca** ejecuta `.delay()` de Celery dentro
del loop (el cliente es síncrono y Redis podría colgar). El event loop hace
`put_nowait()` (no bloqueante) sobre una cola **thread-safe** `queue.Queue(maxsize)` y un
**hilo publicador** dedicado la consume y hace el `.delay()` fuera del loop. No se usa
`asyncio.Queue` para esto porque **no** es segura para consumirse desde otro hilo. Así la
latencia o una caída momentánea de Redis no congela las conexiones ni los heartbeats.

**Cuidados:** contadores `queue_depth`, `dropped_metrics_total`, `rate_limited_total`
expuestos en `/stats` y logueados.

## D7. CLI con subcomandos + archivo + env
**Decisión:** entrypoint único con subcomandos (`agent`, `server`, `manager`, `worker`,
`api`, `purge`). Precedencia `CLI > env > archivo > defaults`. Archivo **TOML**
(lectura con `tomllib`, sin dependencias extra) y env con prefijo `TELEMETRY_`.

**Por qué:** cumple "parseo de argumentos por CLI", es cómodo para Docker (env) y evita
duplicar configuración. Un objeto `Settings` inyectado a cada componente.

**Empaquetado:** `pyproject.toml` (setuptools) define el console script `telemetry`; se
instala con `pip install -e .` (requisito para usar `telemetry <subcomando>`).

## D8. Modelo de datos: tablas amplias (Postgres)
**Decisión:** tablas `metrics`, `events`, `agents`.

```sql
CREATE TABLE metrics (
  id BIGSERIAL PRIMARY KEY,
  agent_id TEXT NOT NULL,
  session_id TEXT NOT NULL,
  seq INTEGER NOT NULL,
  agent_ts TIMESTAMPTZ NOT NULL,
  server_recv_ts TIMESTAMPTZ NOT NULL,
  cpu DOUBLE PRECISION,
  ram DOUBLE PRECISION,
  disk DOUBLE PRECISION,
  UNIQUE (agent_id, session_id, seq)
);
CREATE INDEX idx_metrics_agent_ts ON metrics(agent_id, server_recv_ts);

CREATE TABLE events (
  id BIGSERIAL PRIMARY KEY,
  ts TIMESTAMPTZ NOT NULL,
  agent_id TEXT,
  type TEXT NOT NULL,               -- connect/disconnect/threshold/control/ack/timeout/dropped...
  detail JSONB
);
CREATE INDEX idx_events_ts ON events(ts);

CREATE TABLE agents (
  agent_id TEXT PRIMARY KEY,
  hostname TEXT,
  state TEXT,                       -- alive/dead
  last_seen_ts TIMESTAMPTZ,
  current_interval INTEGER,
  last_seq INTEGER,
  updated_ts TIMESTAMPTZ
);
```

**Por qué:** las métricas son fijas (CPU/RAM/disk); columnas amplias simplifican consultas
y dashboard. `UNIQUE(agent_id, session_id, seq)` da dedupe/orden idempotente y evita
colisiones cuando un agente reinicia con `seq` en 0. Postgres maneja concurrencia y
lecturas/escrituras simultáneas sin el candado de escritor único.

**Idempotencia:** `INSERT ... ON CONFLICT (agent_id, session_id, seq) DO NOTHING`.

## D9. Despliegue con docker-compose (stack completo)
**Decisión:** `postgres`, `redis`, `server`, `worker` (escalable), `api`, y un `agent` de
perfil demo. Volumen `pgdata` para Postgres.

**Por qué:** reproducibilidad y suma el aspecto opcional de Docker. Los agentes reales
corren nativos en los hosts monitoreados (o el contenedor demo para pruebas).

**Restricciones:** gestor adaptativo en el **mismo contenedor** que el receptor (comparten
`mp.Queue`). El worker Celery **sí** escala. No hay `beat` ni worker de persistencia
dedicado: la purga se hace con `telemetry purge`.

## D10. Pruebas: unit + demo manual guionizado
**Decisión:** `pytest` sobre funciones puras (protocolo, config, histéresis,
backpressure, dedupe) + un **demo guionizado** (`scripts/demo_*.sh`) que cubre
funcionamiento, caída de worker/Redis, control adaptativo y saturación.

**Por qué:** se prioriza tiempo de desarrollo. **Deuda explícita:** automatizar pruebas de
carga (N agentes) y de recuperación (ver `TODO.md`). La propuesta original las prometía;
quedan como pendientes.

## D11. Estructura del repo: todo bajo `final/`
**Decisión:** `final/pyproject.toml` (entrypoint `telemetry`), `final/src/telemetry/...`,
`final/dashboard/`, `final/doc/`, `final/tests/`, `final/docker/`, `final/scripts/` y los
`.md` dentro de `final/`.

**Por qué:** cumplir el requisito del directorio `final/`. Cada pieza se agrega en commits
incrementales.

## D12. API REST + polling
**Decisión:** `GET /health`, `/stats`, `/agents`, `/agents/{id}`,
`/agents/{id}/metrics?from&to&limit`, `/events?...`; `POST /agents/{id}/control`
(opcional). Dashboard con polling.

**Por qué:** simple de implementar, testear y explicar. WebSocket/SSE queda en TODO.

**Cross-container (`api` ↔ `server`):** como corren en contenedores distintos, `/stats` se
lee del hash Redis `telemetry:stats`, que vuelcan periódicamente el **server**
(`queue_depth`/`dropped`/`rate_limited`, en su RAM) y el **gestor** (`intensive_agents`, en
la RAM del gestor). `POST /control` publica en el canal Redis Pub/Sub `control_override`
que escucha el Gestor Adaptativo.

**Token en el dashboard:** el dashboard no hardcodea el token; lo pide en la UI y lo guarda
en `sessionStorage`, enviándolo como `Authorization: Bearer` en cada request.

## D13. Token compartido
**Decisión:** `TELEMETRY_AUTH_TOKEN`. El agente lo envía en `hello`; la API exige
`Authorization: Bearer`. Token fuera del repo (`.env`) y no se loguea.

**Por qué:** responde "¿y la seguridad?" con una solución pragmática. TLS/mTLS fuera de
alcance → `TODO.md` (tráfico en claro sobre LAN de confianza).
