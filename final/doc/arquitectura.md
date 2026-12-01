# Arquitectura

Pipeline de Telemetría y Monitoreo Distribuido con Recolección Adaptativa.

<img src="arquitectura.png" alt="Diagrama de arquitectura" width="100%" />

## Diagrama (Mermaid)

> GitHub renderiza Mermaid de forma nativa. El archivo `arquitectura.png` es el mismo
> diagrama exportado como imagen para el informe/PDF.

```mermaid
flowchart LR
    subgraph HostMonitoreado["Host monitoreado (x N)"]
        A["Agente<br/>psutil + TCP client"]
    end

    subgraph Servidor["Host del servidor"]
        R["Receptor asyncio<br/>(sockets + sessions)"]
        Q["Publisher<br/>queue.Queue(maxsize)<br/>+ hilo que hace .delay()"]
        BR["Bridge IPC<br/>(hilo notifier)"]
        M["Gestor Adaptativo<br/>(proceso, estado/histéresis)"]
    end

    subgraph Redis["Redis"]
        B[("Broker/Backend<br/>+ pub/sub + telemetry:stats")]
    end

    subgraph Workers["Celery"]
        P["worker processing<br/>concurrency=N"]
        W["worker persistence<br/>concurrency=1"]
        BT["beat (purga)"]
    end

    DB[("SQLite (WAL)")]
    API["FastAPI"]
    DASH["Dashboard web"]

    A -- "TCP / NDJSON\n(metric, heartbeat)" --> R
    R -- "control / ack" --> A
    R -- "put_nowait (no bloquea)\nprocess_metric / persist_event / update_agent_state" --> Q
    Q -- "hilo publicador: .delay()" --> B
    B --> P
    P -- "persist_metric (chain)" --> B
    B --> W
    W -- "INSERT OR IGNORE" --> DB
    BT -- "DELETE old (schedule)" --> W
    P -- "pub processed_metrics" --> B
    B -- "pub/sub" --> M
    M -- "comandos (mp.Queue)" --> BR
    BR -- "call_soon_threadsafe" --> R
    R -- "status/ack (mp.Queue)" --> M
    R -- "stats hash (cada X s)" --> B
    M -- "stats intensive_agents" --> B
    API -- "lee telemetry:stats" --> B
    API -- "pub control override" --> B
    B -- "control override" --> M
    API -- "SQL (query_only)" --> DB
    API -- "HTTP JSON" --> DASH
```

## Nodos y conectividad

| Origen → destino | Mecanismo | Propósito |
|---|---|---|
| Agente → receptor | TCP persistente (NDJSON) | Envío de métricas y heartbeats |
| Receptor → agente | TCP persistente | Comandos de control y confirmaciones |
| Receptor → Publisher | `queue.Queue(maxsize)` thread-safe (en proceso) | Encolar con `put_nowait()` sin bloquear el event loop |
| Publisher (hilo) → cola `processing` | Celery `.delay()` (síncrono, fuera del loop) | Publicar `process_metric` |
| Publisher (hilo) → cola `persistence` | Celery `.delay()` (síncrono, fuera del loop) | Publicar `persist_event` / `update_agent_state` (connect/disconnect/heartbeat throttled/dropped y estado) |
| Worker processing → Redis | Pub/Sub | Publicar resumen procesado para el gestor |
| Worker processing → cola `persistence` | Routing Celery (chain) | Entregar métricas procesadas al escritor |
| Worker persistence → SQLite | SQL (transacciones) | Insertar métricas/eventos (escritor único) |
| Beat → cola `persistence` | Schedule Celery | Disparar la purga de datos antiguos |
| Gestor ↔ receptor | **IPC** (`multiprocessing.Queue`) | Comandos y estado de comandos |
| Receptor → Redis (`telemetry:stats`) | Hash (escritura periódica) | Publicar `queue_depth`/`dropped`/`rate_limited` |
| Gestor → Redis (`telemetry:stats`) | Hash (escritura periódica) | Publicar `intensive_agents` (vive en la RAM del gestor) |
| Gestor → cola `persistence` | Celery `persist_event` (routing) | Historial `control`/`ack`/`timeout`/`deferred`/`threshold` |
| FastAPI → Redis (`telemetry:stats`) | Hash (lectura) | `/stats` entre contenedores |
| FastAPI → Redis Pub/Sub | Pub/Sub | Override manual de control → Gestor |
| FastAPI → SQLite | SQL (`query_only`, volumen rw) | Consultas para el dashboard |
| Dashboard → FastAPI | HTTP (REST, polling) | Visualización |

## Por qué esta separación

- La **recepción** (I/O de red, muchas conexiones) queda en un proceso `asyncio` que no
  hace trabajo pesado: solo framing, validación básica y encolado.
- El **procesamiento** es paralelo y distribuible vía **Celery**, desacoplado del
  receptor por una cola de tareas (Redis).
- La **persistencia** tiene un **único escritor** (cola `persistence`, `concurrency=1`),
  lo que evita contención sobre SQLite.
- El **control** se decide en un componente con **estado** (gestor adaptativo) y viaja al
  receptor por **IPC**, porque el socket lo posee el proceso del receptor.

## Asincronismo, concurrencia y paralelismo (dónde está cada uno)

- **Concurrencia de I/O:** event loop de `asyncio` con una tarea por sesión de agente.
- **Paralelismo de CPU:** workers de Celery (procesos) consumiendo la cola `processing`.
- **Serialización de escritura:** un solo worker de persistencia (`concurrency=1`).
- **IPC local:** `multiprocessing.Queue` entre gestor adaptativo y receptor (mismo host).
- **Mensajería distribuida:** Redis como broker/backend y canal pub/sub.

## Puente `asyncio` ↔ `multiprocessing.Queue`

El receptor **no** llama a `queue.get()` dentro del event loop (lo bloquearía). En su
lugar, un **hilo notifier** bloquea en `queue.get(timeout=...)` y entrega los comandos al
loop con `loop.call_soon_threadsafe(...)`. Así se conserva la no-bloqueabilidad y se
mantiene el orden de los comandos.

## Puente `asyncio` ↔ Celery (hilo publicador)

Llamar `process_metric.delay()` directamente dentro del event loop es riesgoso: el cliente
de Celery/kombu es **síncrono** y, si Redis tiene latencia o se cae momentáneamente, la
llamada **bloquea el hilo del event loop** y congela todas las conexiones TCP y heartbeats
de los agentes. Por eso el receptor **no** llama `.delay()`: el event loop hace
`put_nowait()` (no bloqueante) sobre una **cola thread-safe** `queue.Queue(maxsize)` y un
**hilo publicador** dedicado la consume y ejecuta el `.delay()` síncrono fuera del loop.
(No se usa `asyncio.Queue` para esto: **no** es segura para ser consumida desde otro hilo.)
El event loop **jamás** se bloquea por la latencia de Redis y, al haber un único
consumidor, se preserva el orden de encolado.

## Eventos y estado de agentes → SQLite

El receptor no escribe en SQLite, pero sí detecta `connect`, `disconnect`, `heartbeat` y
`dropped`. Para persistirlos, entrega tareas livianas al **hilo publicador** (cola
`events_q` prioritaria), que ejecuta `persist_event.delay()` y `update_agent_state.delay()`
con routing a la cola `persistence` (sin pasar por `processing`). El `heartbeat` se
actualiza **inline en RAM**; para no escribir una fila en cada latido, `update_agent_state`
se encola de forma **throttled** (cada N s) y en `connect`/`disconnect`. Así el **escritor
único** sigue siendo el único que toca la base y queda un camino explícito para todo lo que
no es una métrica.

## Comunicación entre contenedores `api` y `server`

`api` y `server` corren en **contenedores distintos**, así que no comparten RAM:

- Los contadores de `/stats` viven en RAM de **dos** procesos: el **server** publica
  `queue_depth`, `dropped_metrics_total`, `rate_limited_total`, y el **gestor** publica
  `intensive_agents`. Ambos **vuelcan cada X s** en el hash Redis `telemetry:stats`, y
  FastAPI los **lee de ahí**.
- El override manual (`POST /agents/{id}/control`) lo **publica FastAPI en un canal Redis
  Pub/Sub** (`control_override`) que también escucha el **Gestor Adaptativo**; este lo
  traduce en un comando que viaja al receptor por `mp.Queue` y de ahí al agente.

## Despliegue (docker-compose)

| Servicio | Rol | Nota |
|---|---|---|
| `redis` | broker/backend + pub/sub | healthcheck |
| `server` | receptor asyncio **+ gestor adaptativo** (subproceso `multiprocessing`) | expone TCP `:9000` |
| `worker-processing` | Celery `-Q processing` | `--concurrency=N`, escalable |
| `worker-persistence` | Celery `-Q persistence --concurrency=1` | **única instancia**; volumen SQLite |
| `beat` | tareas periódicas (purga) | dispara la purga en la cola `persistence` |
| `api` | FastAPI/uvicorn | volumen SQLite **rw** + `PRAGMA query_only=1` (WAL necesita `-wal`/`-shm`); expone `:8000` |
| `agent` (perfil demo) | agentes simulados | pruebas manuales/demo |

**Restricciones que se respetan:**
- El gestor adaptativo corre en **el mismo host/contenedor** que el receptor (comparten
  `mp.Queue`). No puede ser un contenedor separado. Se crea con contexto **`spawn`** para
  evitar problemas de `fork` con el event loop y los hilos activos.
- `worker-persistence` **no se escala** (rompería el escritor único).
- SQLite vive en un volumen local; la API y el escritor lo comparten **rw** (WAL requiere
  acceso a `-wal`/`-shm`), pero la API abre en modo `query_only` y no escribe. Multi-host
  implicaría migrar a Postgres (ver `TODO.md`).
