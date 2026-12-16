# ROADMAP — Implementación paso a paso

Plan de construcción del código acordado en [`doc/decisiones.md`](doc/decisiones.md).
Cada fase termina con **código que corre + tests + un commit** en la rama `develop`.
El orden respeta dependencias: primero los cimientos (config, protocolo, DB), después los
procesos y al final la integración/despliegue.

> **Estado de implementación:** Fases 1–10 completadas (CLI/configuración, protocolo
> NDJSON, persistencia Postgres, Celery/tareas, agente, receptor asyncio, gestor
> adaptativo, API FastAPI, dashboard, stack Docker Compose con demos e integración/calidad
> final). Queda como deuda declarada la batería de carga 10/50/200 agentes.

## Convenciones

- **Un commit por fase** (mensajes `feat:`, `test:`, `chore:`, `docs:`).
- **Tests en la misma fase** que el código que prueban (pytest).
- Nada de secretos en el repo: token solo en `.env` (ya ignorado).
- Toda decisión de [`doc/decisiones.md`](doc/decisiones.md) tiene su módulo dueño (ver tabla).
- Definición de "terminado" por fase: `pytest -q` verde + `telemetry <cmd> --help` + sin
  `asyncio.Queue` en el camino de publicación + sin escritura a Postgres desde el event loop
  del receptor (las escrituras van por tareas Celery).

## Mapa decisión → módulo

| Decisión | Módulo(s) |
|---|---|
| D1 Celery+Redis / IPC | `celery_app.py`, `server/notifier.py` |
| D2 Postgres (concurrencia nativa) | `persistence/db.py`, `persistence/repository.py`, `workers/tasks.py` |
| D3 gestor + IPC | `control/manager.py`, `server/notifier.py` |
| D4 NDJSON + heartbeat | `protocol.py`, `agent/client.py`, `server/session.py` |
| D5 histéresis CPU | `control/state.py`, `control/manager.py` |
| D6 backpressure | `server/session.py`, `server/publisher.py`, `server/stats.py` |
| D7 CLI/config | `cli.py`, `config.py` |
| D8 modelo de datos | `persistence/schema.sql`, `persistence/repository.py` |
| D9 docker-compose | `docker/` |
| D10 pruebas | `tests/`, `scripts/demo_*.sh` |
| D11 estructura `final/` | `pyproject.toml`, árbol `src/` |
| D12 API REST | `api/`, `dashboard/` |
| D13 token | `protocol.py` (hello), `api/deps.py`, `server/session.py` |

---

## Fase 0 — Esqueleto y empaquetado

**Objetivo:** que `pip install -e final/` funcione y exista el comando `telemetry`.

Pasos:
1. Crear **`final/pyproject.toml`** (setuptools, `package-dir = {"" = "src"}`,
   `requires-python >= 3.11`, deps de `requirements.txt`). El paquete se instala desde
   `final/`: `pip install -e final/` (o `cd final && pip install -e .`).
2. Declarar el console script: `telemetry = "telemetry.cli:main"`.
3. Crear `final/src/telemetry/__init__.py`, `__main__.py` y subpaquetes.
4. `python -m telemetry` debe despachar a `main()`.
5. Alinear el **contexto de build**: el `Dockerfile` usa `final/` como contexto y respeta
   `package-dir`; no asumir el root del repo.

Aceptación:
- `pip install -e final/` sin errores.
- `telemetry --help` lista los subcomandos.
- `docker build -f docker/Dockerfile .` (contexto `final/`) no rompe rutas relativas.
- `pytest -q` corre (0 tests).

Commit sugerido: `chore: package skeleton and telemetry entrypoint`.

---

## Fase 1 — Configuración y CLI

**Objetivo:** precedencia `CLI > env (TELEMETRY_*) > TOML > defaults` (D7).

Pasos:
1. `config.py`: dataclass `Settings` con defaults; carga TOML con `tomllib`; lee
   `TELEMETRY_*`; aplica overrides de argparse.
2. `cli.py`: subparsers `agent|server|manager|worker|api|purge`; cada uno arma su
   `Settings` y llama a su `run()`; `--config`, `--auth-token`, `--bind`, `--interval`, etc.
   (sin subcomando `beat`: la purga es manual con `purge`).
3. `logging.py`: logging configurable (nivel por env), sin imprimir el token.
4. Util de apagado ordenado (`SIGTERM`/`SIGINT`) reutilizable.
5. Tests: defaults, TOML, env, precedencia CLI (usar `monkeypatch`).

Aceptación:
- `telemetry server --help` y `telemetry agent --help` muestran flags correctos.
- Test de precedencia pasa.

Commit sugerido: `feat: settings resolution and CLI subcommands`.

---

## Fase 2 — Protocolo compartido

**Objetivo:** contrato NDJSON único para agente/servidor (D4, D13).

Pasos:
1. `protocol.py`: dataclasses/TypedDict para `hello`, `hello_ack`, `metric`, `heartbeat`,
   `control`, `ack`, `error`; campo `v: 1`.
2. `encode(msg) -> bytes` (JSON + `\n`) y framing de entrada con **límite de línea**.
3. Validación de esquema y token en `hello`; errores tipados (`ProtocolError`).
4. Identificadores: `agent_id` estable, `session_id` (uuid4 por ejecución), `seq` por
   sesión, `command_id` para control/ack.
5. Tests: round-trip, línea partida en varios `read`, línea > límite, JSON inválido, campo
   faltante, versión incompatible.

Aceptación:
- Framer devuelve mensajes completos aunque lleguen en trozos.
- Mensaje inválido produce `error` sin tumbar el proceso.

Commit sugerido: `feat: NDJSON protocol with framing and validation`.

---

## Fase 3 — Persistencia (Postgres)

**Objetivo:** esquema y repositorio listos para writers concurrentes (D2, D8).

Pasos:
1. `persistence/schema.sql`: tablas `metrics`, `events`, `agents` + índices de `doc/decisiones.md`.
2. `persistence/db.py`: `connect()` con `psycopg` (sincronización desde tareas Celery) y
   URL desde `Settings.db_url`.
3. `persistence/repository.py`: `insert_metric` (`INSERT ... ON CONFLICT DO NOTHING`),
   `insert_event`, `upsert_agent_state`, `purge_older_than(days)` y consultas para la API.
4. Inicialización del esquema idempotente (`CREATE TABLE IF NOT EXISTS`).
5. Tests con DB temporal/contenerizada: dedupe por `(agent_id, session_id, seq)`, upsert
   de agente y purga por fecha.

Aceptación:
- Insertar la misma métrica dos veces deja 1 fila.
- `purge_older_than` borra solo lo anterior al corte.

Commit sugerido: `feat: postgres schema and repository`.

---

## Fase 4 — Celery, tareas y worker único escalable

**Objetivo:** cola de tareas distribuida con worker único escalable (D1, D2).

Pasos:
1. `celery_app.py`: broker/backend desde `Settings`, serializador JSON, `acks_late` acorde
   a idempotencia. **Sin `task_routes` ni cola `persistence`**: todo va a `tasks` (o `default`).
2. `workers/tasks.py`: `process_metric` valida/normaliza, calcula derivados/flags, persiste
   en Postgres con el repositorio y publica resumen en `processed_metrics`.
   También implementa `persist_event`, `update_agent_state` y `purge`.
3. `purge`: comando manual (`telemetry purge --days N`) que encola/ejecuta la tarea; **no**
   se usa Celery Beat.
4. Tests: funciones puras de procesamiento, persistencia idempotente en `task_always_eager`
   con DB temporal y purge.

Aceptación:
- `process_metric` persiste en Postgres y publica `processed_metrics`.
- Reentrega de la misma tarea no duplica métricas (`ON CONFLICT DO NOTHING`).
- No existen `worker-persistence`, cola `persistence` ni `beat`.

Commit sugerido: `feat: celery tasks with postgres persistence`.

---

## Fase 5 — Agente

**Objetivo:** agente autónomo con reconexión y control (D4, D5, D13).

Pasos:
1. `agent/collector.py`: CPU/RAM/disco con `psutil` (CPU no bloqueante con `interval=None`
   + espera propia).
2. `agent/client.py`: TCP persistente, `hello` con token/`agent_id`/`session_id`, envío de
   `metric` con `seq` incremental, `heartbeat` cuando no hay métrica nueva.
3. Manejo de `control`: cambiar intervalo, responder `ack` (`applied`/`rejected`).
4. Política fija de `session_id`/`seq`: `session_id` se genera **una sola vez al iniciar el
   proceso** y `seq` **nunca se reinicia en una reconexión TCP**; solo se reinicia si se
   reinicia el proceso (que genera un `session_id` nuevo). Trampa a evitar: reutilizar el
   mismo `session_id` y volver `seq` a 0 al reconectar haría que `ON CONFLICT DO NOTHING`
   descarte en silencio todas las métricas nuevas.
5. Reconexión con **backoff + jitter**; al reconectar, `hello` con el **mismo** `session_id`
   y `seq` continuando.
6. Tests: collector con `psutil` mockeado; cliente contra un servidor TCP falso (framing,
   hello/hello_ack, ack).

Aceptación:
- El agente cambia de 10 s a 1 s al recibir `control`.
- Si se cae el servidor, reintenta y se reconecta sin colgar.
- Tras reconectar, `seq` continúa (no vuelve a 0); un reinicio de proceso cambia `session_id`.

Commit sugerido: `feat: telemetry agent with collector, protocol and reconnect`.

---

## Fase 6 — Receptor asyncio

**Objetivo:** muchas conexiones sin bloquear el loop (D3, D4, D6, D13).

Pasos:
1. `server/app.py`: `asyncio.start_server`, registro de sesiones (`agent_id → sesión`),
   una tarea por conexión, timeouts de lectura y cierre ordenado.
2. `server/session.py`: framing/validación, auth por token en `hello`, rate-limit
   token-bucket, backpressure. **Nunca** llama `.delay()`: encola todo con `put_nowait()`
   hacia el publicador (métricas en `metrics_q`; eventos/estado en `events_q` prioritaria).
3. `server/publisher.py`: hilo único que consume **dos colas** (`events_q` prioritaria y no
   descartable; `metrics_q` acotada/droppable) y ejecuta **todos** los `.delay()` del
   receptor fuera del event loop: `process_metric`, `persist_event` y `update_agent_state` van a la única cola `tasks`;
   contabiliza `dropped`/`rate_limited`.
4. `server/notifier.py`: drena `mp.Queue` de comandos con `get(timeout=...)` y entrega con
   `loop.call_soon_threadsafe`; envía `control` por el socket y publica `ack`/timeout en la
   `mp.Queue` de estado.
5. `server/stats.py`: vuelca `queue_depth`/`dropped_metrics_total`/`rate_limited_total` en
   el hash Redis `telemetry:stats` cada X s.
6. `server/main.py`: arranca server + publisher + notifier y, con contexto **`spawn`**,
   lanza el Gestor Adaptativo (salvo modo `manager` standalone).
7. Tests: framing/auth, backpressure no bloqueante, bridge notifier, contadores.

Aceptación:
- Un cliente lento NO bloquea a los demás.
- `server/session.py` no contiene ninguna llamada `.delay()` (solo `put_nowait`).
- Redis caído no bloquea el loop ni siquiera al conectar/desconectar un agente.

Commit sugerido: `feat: asyncio receiver with publisher thread and IPC bridge`.

---

## Fase 7 — Gestor Adaptativo

**Objetivo:** decisión con estado e histéresis aislada del loop (D3, D5).

Pasos:
1. `control/state.py`: funciones puras de decisión (`NORMAL ↔ INTENSIVO`), con
   `trigger_threshold`/`trigger_sustain`, `recover_threshold`/`recover_sustain`,
   `min_dwell`, `max_intensive_agents`, y reset por `session_id`.
2. `control/manager.py`: proceso `spawn`; se suscribe a `processed_metrics` y
   `control_override`; mantiene estado por agente; emite `control` con `command_id` por
   `mp.Queue`; consume resultados por la otra `mp.Queue`; publica `intensive_agents` en
   `telemetry:stats`.
3. **Historial de control:** el gestor encola `persist_event.delay(...)` (cola `tasks`) para `control`, `ack`, `timeout`, `deferred` y
   `threshold`. Corre en su
   propio proceso (sin event loop), así que no bloquea al receptor y el dashboard muestra
   el historial completo de control.
4. Override manual: respeta `min_dwell`/cupo o aplica forzado según política acordada.
5. Tests: transiciones (subida/bajada), anti-flapping, cupo, override, reset de sesión.

Aceptación:
- No oscila alrededor del umbral (histéresis + `min_dwell`).
- Nunca supera `max_intensive_agents`; registra `deferred`.
- El historial de control (`control`/`ack`/`timeout`/`deferred`/`threshold`) queda persistido.

Commit sugerido: `feat: adaptive manager with hysteresis state machine`.

---

## Fase 8 — API y dashboard

**Objetivo:** exponer datos y control (D12).

Pasos:
1. `api/main.py`: `GET /health`, `/stats` (hash Redis), `/agents`, `/agents/{id}`,
   `/agents/{id}/metrics?from&to&limit`, `/events?...`; `POST /agents/{id}/control`
   (publica en `control_override`).
2. `api/deps.py`: dependencia de **Bearer token**; conexión Postgres de solo lectura para consultas; ejecutar consultas bloqueantes
   en threadpool.
3. Esquemas de respuesta (pydantic) y paginación/límites.
4. `dashboard/index.html` (+ `app.js`/`style.css`): barra superior con **campo de token**
   (se guarda en `sessionStorage`, nunca hardcodeado); `app.js` envía
   `Authorization: Bearer <token>` en cada request. Además: polling de agentes, series
   CPU/RAM/disco, tabla de eventos y formulario de override.
5. Tests: `TestClient` con DB temporal + Redis fake (o monkeypatch) para endpoints y auth.

Aceptación:
- `/stats` refleja datos aun cuando API y server están en contenedores distintos.
- Sin token → 401; con token → 200.
- El dashboard funciona pegando el token en la UI (`sessionStorage`), sin editar código.

Commit sugerido: `feat: FastAPI endpoints, auth and polling dashboard`.

---

## Fase 9 — Docker Compose y scripts

**Objetivo:** stack reproducible (D9) y demos (D10).

Pasos:
1. `docker/Dockerfile` (python 3.11-slim, instala el paquete, usuario no root).
2. `docker/docker-compose.yml`: `postgres`, `redis` (healthcheck), `server`, `worker`
   (escalable), `api`, `agent` (perfil `demo`); volumen `pgdata` para Postgres.
3. Variables por `.env`; `depends_on` con healthchecks; no exponer token en logs.
4. `scripts/demo_basic.sh` (flujo feliz) y `scripts/demo_recovery.sh` (matar/levantar
   worker y Redis, ver reconexión/reentrega).
5. `Makefile` opcional (`make up`, `make test`, `make demo`).

Aceptación:
- `docker compose up --build` levanta todo y el dashboard muestra datos.
- `docker compose --profile demo up` agrega agentes simulados.

Commit sugerido: `chore: docker compose stack and demo scripts`.

---

## Fase 10 — Integración, calidad y cierre

**Objetivo:** end-to-end y documentación final.

Pasos:
1. Tests de integración: pipeline real (agente → server → celery eager/real → Postgres → API)
   y caso de recuperación básico.
2. Lint/formato (`ruff`, `ruff format`) y `pytest -q` en verde.
3. Actualizar `README.md`/`INSTALL.md` con comandos reales; marcar `TODO.md` lo hecho.
4. Verificación manual con `docker compose` + captura para el informe.
5. (Deuda declarada) tests de carga 10/50/200 agentes → seguir en `TODO.md`.

Aceptación:
- Flujo completo reproducible desde cero siguiendo `INSTALL.md`.
- CI local (lint + tests) pasa.

Commit sugerido: `test: integration coverage and docs update`.

---

## Orden y dependencias

```
F0 → F1 → F2 → F3 → F4 ─┐
                        ├→ F6 → F7 → F8 → F9 → F10
             F5 ────────┘
```

- F3 (DB) y F4 (tasks) pueden ir en paralelo con F5 (agente).
- F6 necesita F2+F3+F4; F7 necesita F6 (IPC) y F4 (pub/sub); F8 necesita F3 y F7.
- F9 empaqueta F1–F8; F10 cierra.

## Riesgos y mitigaciones

| Riesgo | Mitigación |
|---|---|
| Bloquear el event loop con Celery | `queue.Queue` + hilo publicador desde F2/F6 |
| `.delay()` de eventos dentro de `session.py` | todo `.delay()` ocurre en el publicador (F6) |
| Duplicados por reentrega | `UNIQUE` + `ON CONFLICT DO NOTHING` (F3/F4) |
| Reinicio de agente colisiona `seq` | `session_id` por proceso + `seq` no resetea en reconexión (F2/F5) |
| `fork` con loop/hilos | `multiprocessing.get_context("spawn")` (F6/F7) |
| API lee/ve datos | consultas separadas contra Postgres (F3/F8) |
| Escritura concurrente | Postgres + worker Celery escalable (F3/F4/F9) |
| Oscilación de intervalo | histéresis + `min_dwell` + cupo (F7) |
| Pérdida de heartbeats por backpressure | heartbeat inline / prioridad (F6) |
| Dashboard con token hardcodeado | campo en UI + `sessionStorage` (F8) |
| Token filtrado | `.env` ignorado, no loguear (F1/D13) |

## Checklist global

- [ ] `pip install -e .` y `telemetry --help`
- [ ] Protocolo NDJSON con framing y auth
- [ ] Postgres + dedupe + purga
- [ ] Celery cola `tasks` (sin routing de persistencia)
- [ ] Agente con reconexión y `ack`
- [ ] Receptor sin bloqueo + backpressure
- [ ] Gestor con histéresis y cupo
- [ ] API + dashboard con token
- [ ] Docker Compose completo
- [ ] Tests unit + integración verdes
