# Arquitectura

Pipeline de Telemetría y Monitoreo Distribuido con Recolección Adaptativa.

> **Arquitectura actual:** Postgres reemplaza SQLite y elimina la complejidad que existía
> solo por el single-writer de SQLite (`worker-persistence`, cola `persistence`, `beat`).
> La cola de tareas distribuidas (Celery + Redis) y el IPC (`multiprocessing.Queue`) se
> mantienen.

<p align="center">
  <img src="arquitectura.png" alt="Diagrama de arquitectura" width="100%" />
</p>

## Diagrama (Mermaid)

```mermaid
flowchart LR
    subgraph Hosts["Hosts monitoreados (N)"]
        A["Agente<br/>psutil + TCP client"]
    end

    subgraph ServerHost["Host del servidor"]
        R["Receptor asyncio<br/>(sockets + sessions)"]
        Q["Publisher (hilo)<br/>events_q prioritaria (no drop)<br/>metrics_q acotada (droppable)"]
        BR["Bridge IPC<br/>(hilo notifier)"]
        M["Gestor Adaptativo<br/>(proceso spawn, histéresis)"]
    end

    subgraph Redis["Redis"]
        B[("Broker/Backend Celery<br/>+ pub/sub + telemetry:stats")]
    end

    subgraph Workers["Celery (escalable)"]
        W["worker -Q tasks<br/>concurrency=N"]
    end

    DB[("Postgres<br/>metrics / events / agents")]
    API["FastAPI"]
    DASH["Dashboard web"]

    A -- "TCP / NDJSON\nmetric, heartbeat, ack" --> R
    R -- "control" --> A
    R -- "put_nowait (no bloquea)" --> Q
    Q -- ".delay() fuera del loop" --> B
    B -- "tasks" --> W
    W -- "SQL INSERT/UPSERT" --> DB
    W -- "pub processed_metrics" --> B
    B -- "sub processed_metrics" --> M
    B -- "sub control_override" --> M
    M -- "comandos (mp.Queue)" --> BR
    BR -- "call_soon_threadsafe" --> R
    R -- "ack/timeout (mp.Queue)" --> M
    M -- "persist_event.delay()\n(historial control)" --> B
    R -- "stats hash (cada X s)" --> B
    M -- "intensive_agents" --> B
    API -- "lee telemetry:stats" --> B
    API -- "pub control_override" --> B
    API -- "SQL (lectura)" --> DB
    DASH -- "HTTP JSON (polling) + Bearer" --> API
```

## Nodos y conectividad

| Origen → destino | Mecanismo | Propósito |
|---|---|---|
| Agente → receptor | TCP persistente (NDJSON) | Métricas y heartbeats |
| Receptor → agente | TCP persistente | Comandos de control y confirmaciones |
| Receptor → Publisher | `queue.Queue` thread-safe (en proceso) | `put_nowait()` sin bloquear el event loop |
| Publisher (hilo) → Redis/Celery | `.delay()` síncrono, fuera del loop | Publicar `process_metric` / `persist_event` / `update_agent_state` |
| Worker → Postgres | SQL (transacción) | Persistir métricas/eventos/estado (idempotente) |
| Worker → Redis | Pub/Sub (`processed_metrics`) | Resumen para el gestor |
| Gestor ↔ receptor | **IPC** `multiprocessing.Queue` (dos colas) | Comandos y resultados (`ack`/timeout) por `command_id` |
| Gestor → Redis/Celery | `.delay()` (`persist_event`) | Historial `control/ack/timeout/deferred/threshold` |
| Receptor/Gestor → Redis (`telemetry:stats`) | Hash (escritura periódica) | Contadores para `/stats` entre contenedores |
| API → Redis (`telemetry:stats`) | Hash (lectura) | Endpoint `/stats` |
| API → Redis Pub/Sub (`control_override`) | Pub/Sub | Override manual → Gestor |
| API → Postgres | SQL (lectura) | Consultas para dashboard |
| Dashboard → API | HTTP REST (polling) | Visualización y control |

## Componentes

| Componente | Rol | Escala |
|---|---|---|
| **Agente** | Recolecta CPU/RAM/disco (`psutil`), envía NDJSON, aplica `control`, responde `ack` | 1 por host |
| **Receptor (asyncio)** | Conexiones concurrentes, framing/validación/auth/rate-limit/backpressure; no toca DB | 1 proceso |
| **Publisher (hilo)** | Único punto del receptor que hace `.delay()`; consume `events_q`/`metrics_q` | 1 hilo |
| **Notifier (hilo)** | Drena `mp.Queue` de comandos y entrega al loop con `call_soon_threadsafe` | 1 hilo |
| **Gestor Adaptativo** | Estado + histéresis + cupo; dueño de la decisión | 1 proceso (`spawn`, mismo host que receptor) |
| **Worker Celery** | Procesa métricas, persiste en Postgres, publica `processed_metrics`, ejecuta `purge` | N (escalable) |
| **Redis** | Broker/backend Celery + pub/sub + `telemetry:stats` | 1 |
| **Postgres** | Persistencia (`metrics`, `events`, `agents`) | 1 |
| **FastAPI** | REST + auth Bearer + lectura de Postgres/Redis | 1 |
| **Dashboard** | UI polling; token en `sessionStorage` | estático/servido por API |

## Cómo funciona, paso a paso

La imagen se lee **de izquierda a derecha**: hosts monitoreados → host del servidor →
Redis/Celery/Postgres → API/dashboard. El gestor adaptativo vive dentro del host del
servidor.

1. **Agentes (×N).** Cada host monitoreado corre un agente con `psutil`; mantiene una
   conexión TCP persistente y envía NDJSON con métricas, heartbeats y `ack`. También recibe
   comandos `control`.
2. **Receptor asyncio.** Acepta conexiones concurrentes, reconstruye líneas, valida
   esquema/versión/token, aplica rate-limit y backpressure. **No toca la base ni llama a
   Celery desde el event loop.**
3. **Colas internas y publisher.** El receptor encola con `put_nowait()` en `events_q`
   (prioritaria, no descartable) y `metrics_q` (acotada, droppable). Un hilo publisher
   consume ambas y ejecuta `.delay()` fuera del loop; así una Redis lenta no congela a los
   agentes.
4. **Redis.** Es broker/backend de Celery, canal Pub/Sub (`processed_metrics`,
   `control_override`) y hash `telemetry:stats` con contadores para `/stats`.
5. **Worker Celery.** Consume la cola `tasks` con `concurrency=N`, es stateless y escala
   horizontalmente. Procesa métricas, persiste eventos/estado, ejecuta `purge` y publica
   `processed_metrics`.
6. **Postgres.** Persiste `metrics`, `events` y `agents`; admite writers concurrentes. La
   idempotencia usa `UNIQUE(agent_id, session_id, seq)` + `ON CONFLICT DO NOTHING`.
7. **Gestor Adaptativo.** Proceso `spawn` en el mismo host que el receptor. Se suscribe a
   `processed_metrics` y `control_override`, aplica histéresis (90/75), `min_dwell` y cupo
   de intensivos, y emite comandos con `command_id`.
8. **IPC y notifier.** El gestor manda comandos por `mp.Queue`; un hilo notifier los
   entrega al loop con `call_soon_threadsafe` y el receptor los escribe en el socket. Los
   `ack`/timeout vuelven al gestor por otra cola.
9. **FastAPI.** Expone REST con Bearer token, lee Postgres y `telemetry:stats`, y publica
   overrides manuales en `control_override`.
10. **Dashboard.** Consume la API por HTTP con polling y guarda el token en
    `sessionStorage`, nunca en el código.

**Flujo de una métrica:** agente → TCP → receptor → `metrics_q` → publisher →
`process_metric` → worker → Postgres → `processed_metrics` → gestor. El control sigue el
camino inverso: gestor → IPC → notifier → receptor → agente → `ack` → gestor.

**Flujo de control manual:** dashboard → API → Redis `control_override` → gestor → mismo
camino de control.

**Purga:** `telemetry purge --days N` manual o por cron; **no hay Celery Beat**.

## Qué se eliminó (y por qué)

| Antes | Ahora | Motivo |
|---|---|---|
| SQLite + WAL + PRAGMAs + volumen compartido | **Postgres** | DB real multi-conexión; elimina parches de single-writer |
| `worker-persistence` (`concurrency=1`) + cola `persistence` | **worker Celery normal (escalable)** | El escritor único era solo por SQLite; Postgres maneja concurrencia |
| `beat` (purga periódica) | **`telemetry purge --days N`** (manual/cron) | Proceso extra innecesario para el alcance |
| `INSERT OR IGNORE` / `PRAGMA query_only` | **`ON CONFLICT DO NOTHING`** / SQL normal | Semántica equivalente, nativa de Postgres |

## Flujos clave

### A) Métrica
Agente → TCP → receptor (valida, `put_nowait` en `metrics_q`) → publisher `.delay(process_metric)` → worker Celery:
valida/normaliza/derivados → `INSERT ... ON CONFLICT DO NOTHING` en Postgres → publica `processed_metrics` → gestor decide.

### B) Evento / estado de agente
Receptor detecta connect/disconnect/heartbeat/dropped → `put_nowait` en `events_q` (prioritaria, no droppable) →
publisher `.delay(persist_event/update_agent_state)` → worker escribe en Postgres.
Heartbeat se atiende inline en RAM; `update_agent_state` se persiste **throttled**.

### C) Control adaptativo
`processed_metrics` → gestor (histéresis 90/75, sustain, `min_dwell`, `max_intensive_agents`) → `mp.Queue` →
notifier → socket → agente → `ack` → `mp.Queue` → gestor. Historial de control persistido como `persist_event`.

### D) Override manual
Dashboard `POST /agents/{id}/control` (Bearer) → API publica `control_override` → gestor → mismo camino que C.

### E) Purga (sin beat)
`telemetry purge --days 7` (manual) o cron/timer externo. Sin proceso Celery Beat.

## Backpressure (se mantiene)

- `events_q`: **prioritaria, no descartable** (control/liveness/eventos).
- `metrics_q`: **acotada, droppable** (`put_nowait`, contadores `dropped`/`rate_limited`).
- Heartbeat atendido inline; control por `mp.Queue` (nunca se descarta).
- El receptor nunca llama `.delay()` ni toca DB en el event loop.

## Despliegue (docker-compose)

Servicios: `postgres`, `redis`, `server` (receptor+gestor), `worker` (escalable), `api`, `agent` (profile demo).
Volumen: `pgdata` (Postgres). No se comparte archivo SQLite.

**Restricciones:**
- El gestor corre en el **mismo host/proceso-contenedor** que el receptor (comparten `mp.Queue`). Se crea con `spawn`.
- `worker` **sí** escala (ya no hay escritor único).
- Purga manual/cron, sin `beat`.
