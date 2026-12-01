# Entidades y funcionalidades

Lista de cada entidad del sistema y qué hace. Cada una tiene **una responsabilidad
principal** clara.

## Agente (por equipo monitoreado)
Proceso Python independiente.
- Recolecta CPU, RAM y disco con `psutil` (muestreo no bloqueante: `cpu_percent(interval=None)` + propio `sleep`).
- Mantiene un `agent_id` estable (p. ej. hostname), un `session_id` (UUID generado al
  iniciar el proceso) y `seq` monotónico por sesión, con timestamps UTC. En una reconexión
  TCP mantiene `session_id` y **no** reinicia `seq` (solo un reinicio de proceso cambia la
  sesión).
- Abre una **conexión TCP persistente** con el receptor y envía métricas en **NDJSON**.
- Envía `heartbeat` cuando no hay métricas nuevas (liveness).
- Recibe comandos `control` (cambio de intervalo) y responde `ack` (`applied`/`rejected`).
- Cambia su intervalo de muestreo al aplicar un comando.
- Contempla **desconexiones y reconexión** con backoff.
- Autentica con **token compartido** en `hello`.

## Receptor (proceso servidor, asyncio)
- Acepta **múltiples conexiones concurrentes** con `asyncio.start_server`.
- Mantiene un **registro de sesiones** (`agent_id → sesión/conexión`).
- Reconstruye mensajes completos por **framing NDJSON** (línea + límite de tamaño).
- Valida esquema básico, versión de protocolo y token; rechaza mensajes inválidos con `error`.
- Aplica **rate-limit** por agente y política de **backpressure** (drop/coalesce contabilizado).
- Encola mensajes con `put_nowait()` en una cola **thread-safe** `queue.Queue(maxsize)`; un
  **hilo publicador** la consume y ejecuta el `.delay()` de Celery **fuera del event loop**
  (nunca lo bloquea si Redis tiene latencia).
- Entrega `persist_event` (connect/disconnect/dropped/heartbeat throttled) y
  `update_agent_state` al **hilo publicador** (cola `events_q` prioritaria), que los publica
  con routing a `persistence` (sin pasar por `processing`).
- Atiende `heartbeat` **inline** (liveness en RAM); `update_agent_state` se persiste de
  forma **throttled** (cada N s) y en connect/disconnect, no en cada latido.
- Publica sus contadores (`queue_depth`, `dropped`, `rate_limited`) en el hash Redis
  `telemetry:stats` cada X s para que FastAPI los lea.
- **Drena** la `mp.Queue` de comandos mediante el **hilo notifier** (`call_soon_threadsafe`).
- Envía `control` por el socket del agente y publica el resultado (`ack`/timeout) en la `mp.Queue` de estado.
- No hace procesamiento intensivo ni escribe en SQLite dentro del event loop.

## Sesiones de agentes (tareas asíncronas)
- Una tarea `asyncio` por conexión: lee líneas, despacha mensajes y escribe comandos.
- Controla timeout de lectura y cierre ordenado.

## Publicador de tareas (hilo dentro del receptor)
- Consume **dos colas thread-safe**: `events_q` (prioritaria, no descartable) y
  `metrics_q` (`maxsize`, droppable), y ejecuta `process_metric.delay()`,
  `persist_event.delay()` y `update_agent_state.delay()` de forma **síncrona pero fuera del
  event loop**. Es el **único** punto del receptor donde se llama `.delay()`.
- Evita que la latencia o una caída momentánea de Redis congele las conexiones de los
  agentes.
- Es el único punto del lado del **receptor** que invoca el cliente de Celery (el gestor lo
  hace en su propio proceso).

## Gestor Adaptativo (proceso local con estado)
- Se suscribe por **Redis pub/sub** a `processed_metrics` y al canal `control_override`
  (override manual publicado por la API).
- Mantiene **estado por agente**: intervalo actual, contadores de sostenimiento, timers de histéresis, último `seq`.
- Aplica la **máquina de estados** NORMAL (10 s) ↔ INTENSIVO (1 s) con histéresis y `min_dwell`.
- Respeta la salvaguarda `max_intensive_agents` (no promueve si no hay cupo; registra `deferred`).
- Emite comandos `control` (con `command_id`) a la `mp.Queue` hacia el receptor.
- Consume la `mp.Queue` de estado (receptor → gestor) y registra `applied`/`rejected`/`timeout`.
- Encola `persist_event.delay(...)` (routing a `persistence`) para `control`, `ack`,
  `timeout`, `deferred` y `threshold`, para el historial del dashboard (corre en su propio
  proceso, sin event loop).
- Es el **único dueño** del estado de decisión; los workers son *stateless*.

## Workers de procesamiento (Celery, cola `processing`)
- Validan y **normalizan** métricas.
- Calculan **agregaciones/derivados** y flags de umbral.
- Publican el resumen procesado en Redis pub/sub (`processed_metrics`) para el gestor.
- Encadenan `persist_metric` (routing a la cola `persistence`).
- Sin estado, escalables horizontalmente.

## Worker de persistencia (Celery, cola `persistence`, `concurrency=1`)
- **Único escritor** de SQLite (garantizado por routing + `concurrency=1`).
- Hace `INSERT OR IGNORE` idempotente (dedupe por `UNIQUE(agent_id, session_id, seq)`).
- Ejecuta `persist_metric` (métricas), `persist_event` (connect/disconnect/heartbeat/
  dropped/control/ack/timeout) y `update_agent_state` (tabla `agents`).
- Mantiene/actualiza la tabla `agents` a partir de `update_agent_state`.
- Ejecuta la **purga** de datos antiguos cuando lo dispara `beat`.

## Beat (Celery)
- Programa tareas periódicas (purga por retención, por ejemplo cada hora).
- No escribe en la base; solo encola la tarea de purga.

## SQLite (base de datos local)
- Persiste series de métricas y eventos.
- Configurada en **WAL** + `busy_timeout` para lectura concurrente con el escritor.
- La API comparte el volumen en **rw** pero abre con `PRAGMA query_only=1` (WAL requiere
  acceso a `-wal`/`-shm`); no escribe.
- Aplica retención por tiempo para acotar tamaño.

## FastAPI (servicio de aplicación)
- Expone consultas REST sobre métricas, eventos y estado de agentes (lectura desde SQLite).
- Expone `/health` y `/stats`; los contadores de `/stats` (profundidad de colas, descartes,
  agentes en intensivo) los lee del hash Redis `telemetry:stats` que escriben el **server**
  (`queue_depth`/`dropped`/`rate_limited`) y el **gestor** (`intensive_agents`).
- Protege con **token** (`Authorization: Bearer`).
- **Override manual** de intervalo vía `POST /agents/{id}/control` (opcional): publica en
  el canal Redis Pub/Sub `control_override`, que escucha el Gestor Adaptativo
  (comunicación `api` ↔ `server` entre contenedores).

## Dashboard (interfaz web)
- Consume la API por **HTTP con polling**.
- Pide el **token** en la barra superior (guardado en `sessionStorage`) y lo envía como
  `Authorization: Bearer`; no se hardcodea en el repo.
- Muestra series de CPU/RAM/disco, estado de agentes e historial de eventos/controles.

## CLI (entrypoint único)
- Subcomandos: `agent`, `server`, `manager`, `worker`, `beat`, `api`, `purge`.
- `server` lanza el gestor adaptativo como **subproceso** (contexto `spawn`); `manager`
  existe para correrlo **standalone** en desarrollo.
- Config por **flags > env (`TELEMETRY_*`) > archivo TOML > defaults**.
- Ejecuta cada componente con la configuración resuelta.

## Redis
- Broker y result backend de Celery.
- Canal **pub/sub** `processed_metrics` (workers → gestor).
- Canal **pub/sub** `control_override` (API → gestor) para override manual.
- Hash `telemetry:stats` (server y gestor escriben; API lee).
- Techo de profundidad de colas monitoreado para backpressure.
