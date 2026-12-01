# INFO — Decisiones principales de diseño y su justificación

Breve informe de las decisiones estructurales del sistema. El detalle completo está en
[`doc/decisiones.md`](doc/decisiones.md).

## Asincronismo vs. multiprocessing en el receptor
El receptor usa **`asyncio`**, no un hilo/proceso por conexión. El trabajo es de I/O
(esperar datos de muchos agentes) y las conexiones son persistentes y de baja actividad:
un **event loop** administra miles de conexiones sin el coste de miles de hilos. El
trabajo pesado de CPU **no** se hace en el loop: se deriva a Celery. Conclusión: `asyncio`
para concurrencia de I/O; **multiprocessing** solo para el plano de control y para
procesos con estado propio.

## Por qué cola de tareas distribuidas (Celery + Redis)
La consigna pide una **cola de tareas distribuidas**. `multiprocessing.Queue` es IPC
**local** (un host); no distribuye trabajo entre máquinas. Celery + Redis sí: el
procesamiento es paralelo, desacoplado del receptor y **escalable a otros hosts**. Se
reserva `multiprocessing.Queue` para el **plano de control** (IPC OS-level genuino), donde
tiene una justificación clara: el socket lo posee el proceso del receptor, así que los
comandos del gestor deben cruzar procesos localmente.

## Por qué un único escritor hacia SQLite
Múltiples workers escribiendo SQLite generarían contención y bloqueos. Se rutea
`persist_metric` a una cola **`persistence` con `concurrency=1`** (un solo escritor),
garantizado por el routing de Celery. SQLite se configura en **WAL** para permitir lectores
concurrentes (FastAPI) sin bloquear al escritor. La idempotencia
(`UNIQUE(agent_id, session_id, seq)` + `INSERT OR IGNORE`) vuelve segura la reentrega de Celery.

## Por qué NDJSON
TCP es un flujo de bytes y no conserva límites de mensaje. **NDJSON** (un JSON por línea
terminado en `\n`) da un framing simple, legible y fácil de depurar, con límite de tamaño
por línea y validación de esquema.

## Por qué un gestor adaptativo con estado e IPC
La **histéresis** requiere estado temporal por agente (sostenimiento, `min_dwell`, cupo de
agentes en intensivo). Ese estado se concentra en un **proceso local** (gestor adaptativo),
lo que también aísla fallos del event loop. La comunicación con el receptor usa
`multiprocessing.Queue` en ambos sentidos (comandos y resultados), con un **hilo notifier**
que evita bloquear el loop (`call_soon_threadsafe`). Los workers Celery quedan *stateless*.

## Por qué muestreo adaptativo CPU-only con histéresis
Es el aporte distintivo y acota el alcance. La histéresis (activar >90 %, recuperar <75 %
sostenido + `min_dwell`) evita oscilaciones. Se agrega una salvaguarda
(`max_intensive_agents`) porque muestrear más rápido **agrega carga** justo cuando la CPU
está alta (efecto avalancha). Los valores son iniciales y se validan experimentalmente.

## Por qué backpressure bounded + prioridad
Colas sin tope pueden agotar memoria/disco. Se separan dos clases: control/heartbeat
(nunca se descartan; heartbeat inline y control por `mp.Queue`) y métricas
(drop/coalesce con contadores). El receptor puede forzar subir el intervalo cuando la
profundidad global crece. Todo descarte se registra.

## Por qué el receptor no llama a Celery dentro del event loop
El cliente de Celery/kombu es **síncrono**: llamar `process_metric.delay()` dentro de
`asyncio` bloquearía el loop si Redis tiene latencia o se cae, congelando todas las
conexiones y heartbeats. Por eso el receptor hace `put_nowait()` sobre una cola
**thread-safe** `queue.Queue(maxsize)` y un **hilo publicador** ejecuta el `.delay()` fuera
del loop (no `asyncio.Queue`, que no es segura entre hilos). El event loop nunca se bloquea.

## Eventos y comunicación entre contenedores
Lo que no es una métrica (connect/disconnect/heartbeat/dropped y estado del agente) se
entrega al **hilo publicador** (cola prioritaria `events_q`), que ejecuta `persist_event` /
`update_agent_state` con routing a la cola `persistence`, sin pasar por `processing`, para
que las escriba el mismo escritor único. El gestor también encola su historial de control
(`control`/`ack`/`timeout`/`deferred`/`threshold`) a `persistence`. Como `api` y `server`
corren en contenedores distintos, los contadores de `/stats` se comparten por un hash Redis
(`telemetry:stats`): el server publica queue/drop/rate y el gestor publica
`intensive_agents`. El override manual de control viaja por un canal Redis Pub/Sub
(`control_override`) que escucha el Gestor Adaptativo.

## Por qué SQLite (y su límite)
SQLite es suficiente para un servidor único, sin infraestructura extra y con excelente
soporte transaccional. Su límite es no ser un archivo de red: si se distribuye a varios
hosts, corresponde migrar a PostgreSQL (anotado en `TODO.md`).

## Por qué token compartido (y su límite)
Un **token** en `hello` (agente) y en `Authorization: Bearer` (API) resuelve el control de
acceso básico sin montar PKI. **No** hay cifrado: TLS/mTLS queda fuera de alcance y se
asume LAN de confianza (ver `TODO.md`).

## Herramientas de la cátedra usadas
Sockets concurrentes (receptor TCP), asincronismo de I/O (`asyncio`), IPC
(`multiprocessing.Queue`), cola de tareas distribuidas (Celery + Redis) y parseo por CLI
(`argparse`), más extras: SQLite, Docker y dashboard web.
